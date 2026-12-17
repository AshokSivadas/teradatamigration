"""Estate scan: read every configured repository once, build one lineage graph, derive levels and flags,
and cut one discovery record (scan.json) per table that has a producer.

Steps
  1 inventory   list and classify every file                       -> estate/inventory.csv
  2 parse       facts per file: writes, reads, calls
  3 graph       nodes (tables, code) and edges (writes, reads, calls, depends_on, triggers)
  4 resolve     producers, consumers and flags per table           -> estate/tables.csv
  5 levels      longest path from a source; cycles grouped          -> estate/graph.json
  6 records     one scan.json per produced table                    -> records/<TABLE>/scan.json
  7 diff        what changed since the previous scan                -> estate/scan_diff.json
"""
from __future__ import annotations

import csv
import fnmatch
import json
import re
import subprocess
from collections import defaultdict
from pathlib import Path

import yaml

from ..hashing import hash_json
from .code import is_procedure, parse_procedure, parse_script
from .ddl import apply_columns_csv, parse_ddl_text
from .informatica import is_powercenter, parse_powercenter
from . import lineage
from .mapping import combine, map_code
from .orchestration import parse_job, parse_shell, substitute
from .sql import split_statements, analyse_statement

PII_PATTERNS = re.compile(r"(MEMBER_ID|MEMBER_NO|PNR|EMAIL|PHONE|MOBILE|PASSPORT|FIRST_NAME|LAST_NAME|FULL_NAME|DOB|BIRTH)", re.I)
DEFAULT_EXCLUDE = [".git/*", "*/.git/*", "seed/*", "*/seed/*", "tests/*", "*/tests/*", "test/*", "*/test/*",
                   "node_modules/*", "*/node_modules/*", ".venv/*", "*/.venv/*"]
PRODUCER_TYPE = {"bteq": "bteq", "sql_script": "bteq", "stored_procedure": "stored_procedure",
                 "infa_mapping": "informatica", "view": "other", "manual": "other"}
CODE_KINDS = set(PRODUCER_TYPE)


# ----------------------------------------------------------------------------------- config
def repos_to_scan(cfg: dict, base: Path) -> list[dict]:
    """config.yaml 'repos' entries are either  name: path  or  name: {path, scan, include, exclude}."""
    out = []
    for name, v in (cfg.get("repos") or {}).items():
        v = {"path": v} if isinstance(v, str) else dict(v)
        if v.get("scan", True) is False:
            continue
        out.append({"name": name, "path": (base / v["path"]).resolve(),
                    "include": v.get("include", ["."]), "exclude": v.get("exclude", []) + DEFAULT_EXCLUDE})
    return out


def git_commit(path: Path) -> str:
    out = subprocess.run(["git", "-C", str(path), "rev-parse", "--short", "HEAD"], capture_output=True, text=True)
    return out.stdout.strip() or "uncommitted"


def _t(name: str) -> str:
    return name if name.startswith(("table:", "external:")) else f"table:{name}"


# ----------------------------------------------------------------------------------- 1 + 2
def classify_sql(text: str) -> str:
    if is_procedure(text):
        return "stored_procedure"
    types = [analyse_statement(s["sql"]).get("type") for s in split_statements(text) if s["kind"] == "sql"]
    if types and all(t.startswith("CREATE_") for t in types):
        return "ddl"
    if types and all(t in ("INSERT_VALUES", "DELETE") for t in types) and "INSERT_VALUES" in types:
        return "seed"
    return "sql_script"


def inventory(repo: dict) -> list[dict]:
    root, rows = repo["path"], []
    for inc in repo["include"]:
        for p in sorted((root / inc).rglob("*")):
            if not p.is_file():
                continue
            rel = p.relative_to(root).as_posix()
            if any(fnmatch.fnmatch(rel, pat) for pat in repo["exclude"]):
                continue
            ext = p.suffix.lower()
            kind = None
            if ext == ".bteq":
                kind = "bteq"
            elif ext == ".sql":
                kind = classify_sql(p.read_text(encoding="utf-8", errors="replace"))
            elif ext == ".xml":
                kind = "powercenter" if is_powercenter(p.read_text(encoding="utf-8", errors="replace")) else None
            elif ext == ".job":
                kind = "azkaban_job"
            elif ext == ".flow":
                kind = "azkaban_flow_unparsed"
            elif ext in (".sh", ".ksh"):
                kind = "shell"
            if kind:
                rows.append({"repo": repo["name"], "path": rel, "kind": kind, "abs": p})
    return rows


def parse_all(files: list[dict]) -> tuple[dict, dict, list[dict]]:
    """Return (objects by id, DDL columns by table, views)."""
    objects, ddl, views = {}, {}, []
    for f in files:
        text = f["abs"].read_text(encoding="utf-8", errors="replace")
        k, repo, path = f["kind"], f["repo"], f["path"]
        objs = []
        if k == "ddl":
            tables, vws = parse_ddl_text(text)
            ddl.update(tables)
            for v in vws:
                objs.append({"id": f"view:{v['name']}", "kind": "view", "repo": repo, "path": path, "name": v["name"],
                             "start": v["start"], "end": v["end"], "writes": [v["name"]], "reads": v["sources"],
                             "calls": [], "statements": [], "unparsed": 0, "dynamic_sql": False})
            f["objects"] = len(tables) + len(vws)
        elif k in ("bteq", "sql_script"):
            objs = [parse_script(text, repo, path)]
        elif k == "stored_procedure":
            objs = [parse_procedure(text, repo, path)]
        elif k == "powercenter":
            try:
                objs = parse_powercenter(text, repo, path)
            except Exception as e:  # malformed XML: keep going, report it
                f["error"] = str(e)[:200]
        elif k == "azkaban_job":
            objs = [parse_job(text, repo, path)]
        elif k == "shell":
            objs = [parse_shell(text, repo, path)]
        for o in objs:
            o["lines"] = o.get("lines") or len(text.splitlines())
            objects[o["id"]] = o
        f.setdefault("objects", len(objs))
        f["statements"] = sum(len(o.get("statements", [])) for o in objs)
        f["unparsed"] = sum(o.get("unparsed", 0) for o in objs)
    return objects, ddl, views


# ----------------------------------------------------------------------------------- 3 graph
def _lines_writing(obj: dict, table: str) -> tuple[int, int]:
    sts = [s for s in obj.get("statements", []) if s.get("target") and _t(s["target"]) == table]
    if sts:
        return min(s["start"] for s in sts), max(s["end"] for s in sts)
    return obj.get("start", 1), obj.get("end", obj.get("lines", 1))


def build_graph(objects: dict, overrides: dict) -> list[dict]:
    edges: list[dict] = []
    by_kind = defaultdict(list)
    for o in objects.values():
        by_kind[o["kind"]].append(o)

    def edge(frm, to, kind, obj=None, start=None, end=None, **extra):
        e = {"from": frm, "to": to, "kind": kind}
        if obj is not None:
            e.update({"repo": obj["repo"], "path": obj["path"],
                      "start": start or obj.get("start", 1), "end": end or obj.get("end", obj.get("lines", 1))})
        e.update(extra)
        edges.append(e)

    # human-provided producers (overrides/overrides.yaml, section "edges")
    for m in overrides.get("edges", []) or []:
        oid = f"manual:{m['producer']}"
        objects[oid] = {"id": oid, "kind": "manual", "repo": "overrides", "path": "overrides/overrides.yaml",
                        "name": m["producer"], "writes": [m["writes"]], "reads": m.get("reads", []), "calls": [],
                        "statements": [], "unparsed": 0, "dynamic_sql": False, "lines": 0,
                        "author": m.get("author", "unknown"), "reason": m.get("reason", "")}

    # data edges
    for o in objects.values():
        if o["kind"] not in CODE_KINDS:
            continue
        for w in o.get("writes", []):
            s, e = _lines_writing(o, _t(w))
            edge(o["id"], _t(w), "writes", o if o["kind"] != "manual" else None, s, e)
        for r in o.get("reads", []):
            edge(_t(r), o["id"], "reads", o if o["kind"] != "manual" else None)

    # calls between code
    procs = {o["name"]: o["id"] for o in by_kind["stored_procedure"]}
    for o in list(objects.values()):
        for c in o.get("calls", []) or []:
            if o["kind"] in ("bteq", "sql_script", "stored_procedure"):
                target = procs.get(c) or f"proc:{c}"
                if target not in objects:
                    objects[target] = {"id": target, "kind": "missing_procedure", "name": c, "repo": "", "path": "",
                                       "writes": [], "reads": [], "calls": []}
                st = next((s for s in o["statements"] if s.get("calls") == c), {})
                edge(o["id"], target, "calls", o, st.get("start"), st.get("end"))
            elif o["kind"] in ("infa_workflow", "infa_session"):
                edge(o["id"], c, "calls", o)

    # orchestration: job -> shell -> bteq / workflow / dag ; job -> job
    scripts = {(o["repo"], o["path"]): o["id"] for o in by_kind["bteq"] + by_kind["sql_script"]}
    shells = {(o["repo"], o["path"]): o for o in by_kind["shell"]}
    workflows = {o["name"]: o["id"] for o in by_kind["infa_workflow"]}
    jobs_by_name = defaultdict(list)
    for j in by_kind["azkaban_job"]:
        jobs_by_name[j["name"]].append(j)

    def find_file(repo, ref, table):
        ref = re.sub(r"\$\{?\w+\}?/?", "", ref).lstrip("./")
        if (repo, ref) in table:
            return table[(repo, ref)]
        cands = [v for (r, p), v in table.items() if p.endswith("/" + ref.rsplit("/", 1)[-1]) or p == ref.rsplit("/", 1)[-1]]
        same = [v for v in cands if (v["repo"] if isinstance(v, dict) else v.split(":")[1]) == repo]
        pick = same or cands
        return pick[0] if len(pick) == 1 else None

    def link_shell(sh: dict, seen: set):
        if sh["id"] in seen:
            return
        seen.add(sh["id"])
        for b in sh["bteq"]:
            if "$" in b:                      # filled per job from its arguments, see below
                continue
            sid = find_file(sh["repo"], b, scripts)
            if sid:
                edge(sh["id"], sid, "calls", sh, 1, sh["lines"])
        for wf in sh["workflows"]:
            if wf in workflows:
                edge(sh["id"], workflows[wf], "calls", sh, 1, sh["lines"])
        for d in sh["dags"]:
            if "$" not in d:
                edge(sh["id"], f"external:airflow:{d}", "triggers", sh, 1, sh["lines"])
        for s2 in sh["scripts"]:
            child = find_file(sh["repo"], s2, shells)
            if child:
                edge(sh["id"], child["id"], "calls", sh, 1, sh["lines"])
                link_shell(child, seen)

    seen: set = set()
    for j in by_kind["azkaban_job"]:
        if j["script"]:
            sh = find_file(j["repo"], j["script"], shells)
            if sh:
                edge(j["id"], sh["id"], "calls", j, 1, j["lines"])
                link_shell(sh, seen)
                if sh["pmcmd"] and sh["uses_args"]:
                    for a in j["args"]:
                        if a in workflows:
                            edge(j["id"], workflows[a], "calls", j, 1, j["lines"], via=sh["path"])
                # shared scripts that take the BTEQ file or DAG name from the job's arguments
                for b in sh["bteq"]:
                    if "$" in b:
                        filled = substitute(b, j["args"], sh["assign"])
                        sid = find_file(j["repo"], filled, scripts) if filled else None
                        if sid:
                            edge(j["id"], sid, "calls", j, 1, j["lines"], via=sh["path"])
                for d in sh["dags"]:
                    if "$" in d:
                        filled = substitute(d, j["args"], sh["assign"])
                        if filled:
                            edge(j["id"], f"external:airflow:{filled}", "triggers", j, 1, j["lines"], via=sh["path"])
        for b in j["inline"]["bteq"]:
            sid = find_file(j["repo"], b, scripts)
            if sid:
                edge(j["id"], sid, "calls", j, 1, j["lines"])
        for d in j["inline"]["dags"]:
            edge(j["id"], f"external:airflow:{d}", "triggers", j, 1, j["lines"])
        for dep in j["dependencies"]:
            cand = [x for x in jobs_by_name.get(dep, []) if x["repo"] == j["repo"]] or jobs_by_name.get(dep, [])
            edge(j["id"], cand[0]["id"] if cand else f"job:?:{dep}", "depends_on", j, 1, j["lines"])

    # what a triggered DAG consumes: tables written by code the same job (or shell) runs
    calls = defaultdict(set)
    for e in edges:
        if e["kind"] == "calls":
            calls[e["from"]].add(e["to"])
    writes = defaultdict(set)
    for e in edges:
        if e["kind"] == "writes":
            writes[e["from"]].add(e["to"])
    for e in [e for e in edges if e["kind"] == "triggers"]:
        stack, done, tables = [e["from"]], set(), set()
        while stack:
            n = stack.pop()
            if n in done:
                continue
            done.add(n)
            tables |= writes.get(n, set())
            stack.extend(calls.get(n, ()))
        for t in sorted(tables):
            edges.append({"from": t, "to": e["to"], "kind": "replicated_by", "repo": e.get("repo"),
                          "path": e.get("path"), "start": e.get("start"), "end": e.get("end")})

    # table-level corrections: reads to add or remove for the table's producers
    for table, o in (overrides.get("tables") or {}).items():
        t = _t(table)
        prods = sorted({e["from"] for e in edges if e["kind"] == "writes" and e["to"] == t})
        for r in o.get("remove_reads", []) or []:
            edges[:] = [e for e in edges if not (e["kind"] == "reads" and e["from"] == _t(r) and e["to"] in prods)]
        for r in o.get("add_reads", []) or []:
            for p in prods[:1]:
                edges.append({"from": _t(r), "to": p, "kind": "reads", "repo": "overrides",
                              "path": "overrides/overrides.yaml", "author": o.get("author"), "reason": o.get("reason")})
                objects[p]["reads"] = sorted(set(objects[p].get("reads", [])) | {r.removeprefix("table:")})

    uniq = {}
    for e in edges:
        uniq.setdefault((e["from"], e["to"], e["kind"]), e)
    return sorted(uniq.values(), key=lambda e: (e["kind"], e["from"], e["to"]))


# ----------------------------------------------------------------------------------- 4 + 5
def _sccs(nodes: list[str], succ: dict[str, set]) -> list[list[str]]:
    """Tarjan's algorithm, iterative (no recursion limit on deep estates)."""
    index, low, on, stack, out, counter = {}, {}, set(), [], [], [0]
    for root in nodes:
        if root in index:
            continue
        work = [(root, iter(sorted(succ.get(root, ()))))]
        index[root] = low[root] = counter[0]; counter[0] += 1
        stack.append(root); on.add(root)
        while work:
            v, it = work[-1]
            nxt = next(it, None)
            if nxt is not None:
                if nxt not in index:
                    index[nxt] = low[nxt] = counter[0]; counter[0] += 1
                    stack.append(nxt); on.add(nxt)
                    work.append((nxt, iter(sorted(succ.get(nxt, ())))))
                elif nxt in on:
                    low[v] = min(low[v], index[nxt])
            else:
                work.pop()
                if work:
                    low[work[-1][0]] = min(low[work[-1][0]], low[v])
                if low[v] == index[v]:
                    comp = []
                    while True:
                        w = stack.pop(); on.discard(w); comp.append(w)
                        if w == v:
                            break
                    out.append(sorted(comp))
    return out


def resolve_tables(objects: dict, edges: list[dict], ddl: dict, overrides: dict,
                   dbql_writes: set | None = None) -> dict:
    producers, consumers, replicas = defaultdict(set), defaultdict(set), defaultdict(set)
    for e in edges:
        if e["kind"] == "writes":
            producers[e["to"]].add(e["from"])
        elif e["kind"] == "reads":
            consumers[e["from"]].add(e["to"])
        elif e["kind"] == "replicated_by":
            replicas[e["from"]].add(e["to"])
    nodes = sorted(set(producers) | set(consumers) | {f"table:{t}" for t in ddl})

    # table -> table edges through code; self-reads are incremental loads, not dependencies
    succ, incremental = defaultdict(set), set()
    for t in nodes:
        for code in consumers.get(t, ()):
            for out in objects.get(code, {}).get("writes", []):
                out = _t(out)
                if out == t:
                    incremental.add(t)
                else:
                    succ[t].add(out)
    comps = _sccs(nodes, succ)
    comp_of = {n: i for i, c in enumerate(comps) for n in c}
    pred_c = defaultdict(set)
    for a, bs in succ.items():
        for b in bs:
            if comp_of[a] != comp_of[b]:
                pred_c[comp_of[b]].add(comp_of[a])
    level_c: dict[int, int] = {}
    for ci in reversed(range(len(comps))):   # Tarjan emits components sinks-first; reversed = sources first
        level_c[ci] = 1 + max((level_c[p] for p in pred_c[ci]), default=-1)

    # reachability from orchestration, to flag unscheduled producers
    called = defaultdict(set)
    for e in edges:
        if e["kind"] == "calls":
            called[e["from"]].add(e["to"])
    scheduled = set()
    stack = [o["id"] for o in objects.values() if o["kind"] == "azkaban_job"]
    while stack:
        n = stack.pop()
        if n in scheduled:
            continue
        scheduled.add(n)
        stack.extend(called.get(n, ()))
        if objects.get(n, {}).get("kind") == "infa_session":
            stack.extend(objects[n].get("calls", []))

    declared = {_t(x["table"] if isinstance(x, dict) else x) for x in overrides.get("sources", []) or []}
    tables = {}
    for t in nodes:
        prods = sorted(producers.get(t, ()))
        cons = sorted(consumers.get(t, ()))
        flags = []
        if t.startswith("external:"):
            flags.append("external_source" if not prods else "external_target")
        elif not prods:
            flags.append("declared_source" if t in declared else "no_producer_found")
        if len(prods) > 1:
            flags.append("multiple_producers")
            if not cons:
                flags.append("control_table")
        if prods and not cons and not replicas.get(t) and "control_table" not in flags:
            flags.append("no_consumer")
        if t.startswith("table:") and t.removeprefix("table:") not in ddl \
                and not any(objects.get(p, {}).get("kind") == "view" for p in prods):
            flags.append("no_ddl")
        if len(comps[comp_of[t]]) > 1:
            flags.append("cycle")
        if t in incremental:
            flags.append("incremental")
        if any(objects[p].get("unparsed") for p in prods if p in objects):
            flags.append("unparsed_in_producer")
        if any(objects[p].get("dynamic_sql") for p in prods if p in objects):
            flags.append("dynamic_sql_in_producer")
        if prods and not any(p in scheduled or objects.get(p, {}).get("kind") in ("view", "manual") for p in prods):
            flags.append("not_scheduled")
        if dbql_writes is not None and t.startswith("table:") and not prods and t.removeprefix("table:") in dbql_writes:
            flags.append("written_in_dbql_no_producer_in_code")
        tables[t] = {"level": level_c[comp_of[t]], "producers": prods, "consumers": cons,
                     "replicated_by": sorted(replicas.get(t, ())), "flags": flags,
                     "cycle_group": comps[comp_of[t]] if len(comps[comp_of[t]]) > 1 else []}
    return tables


# ----------------------------------------------------------------------------------- 6 records
def _chain(objects: dict, edges: list[dict], code_id: str) -> tuple[list[str], dict | None]:
    """Walk 'calls' edges upward from a producer to the Azkaban job that runs it."""
    parents = defaultdict(list)
    for e in edges:
        if e["kind"] == "calls":
            parents[e["to"]].append(e["from"])
    path, node, seen = [code_id], code_id, {code_id}
    while parents.get(node):
        cand = sorted(p for p in parents[node] if p not in seen)
        if not cand:
            break
        jobs = [p for p in cand if objects.get(p, {}).get("kind") == "azkaban_job"]
        node = jobs[0] if jobs else cand[0]
        seen.add(node)
        path.append(node)
    path.reverse()
    job = objects.get(path[0]) if objects.get(path[0], {}).get("kind") == "azkaban_job" else None
    def label(p):
        o = objects.get(p, {})
        if not o.get("path"):
            return p
        suffix = f"#{o['name']}" if o["kind"].startswith("infa_") else ""
        return f"{o['repo']}:{o['path']}{suffix}"
    return [label(p) for p in path], job


_MAP_CACHE: dict[str, dict] = {}


def _mapped(obj: dict, table: str, ddl: dict) -> dict | None:
    if obj["kind"] in ("bteq", "sql_script", "stored_procedure"):
        if obj["id"] not in _MAP_CACHE:
            _MAP_CACHE[obj["id"]] = map_code(obj, ddl)
        return _MAP_CACHE[obj["id"]].get(table) or {"cols": {}, "context": []}
    if obj["kind"] == "infa_mapping":
        return (obj.get("column_mapping") or {}).get(table) or {"cols": {}, "context": []}
    return None                                          # view, manual: no code to map


def column_mapping(producers: list[dict], table: str, ddl: dict) -> dict:
    """{"table_context": [...], "columns": [rows]} for one table, from every producer that writes it."""
    return combine(table, [(p, _mapped(p, table, ddl)) for p in producers], ddl.get(table, {}))


MAPPING_FIELDS = ["target_table", "target_column", "kind", "sources", "rule", "steps", "context",
                  "producer", "repo", "path", "start", "end"]


def mapping_rows_for_csv(m: dict, table: str, producer: dict) -> list[dict]:
    """Rows for mapping.csv; the (table) row comes first."""
    out = []
    if m["table_context"]:
        out.append({"target_table": table, "target_column": "(table)", "kind": "context", "sources": "",
                    "rule": "", "steps": "", "context": " | ".join(m["table_context"]),
                    "producer": producer["id"], "repo": producer["repo"], "path": producer["path"],
                    "start": "", "end": ""})
    for r in m["columns"]:
        out.append({**{k: r.get(k, "") for k in MAPPING_FIELDS},
                    "sources": "; ".join(r["sources"]), "steps": " | ".join(r["steps"]),
                    "context": " | ".join(r["context"]),
                    "start": r["start"] or "", "end": r["end"] or ""})
    return out


def other_producer(objects: dict, edges: list[dict], pid: str) -> dict:
    """A producer after the main one, with its own chain (job -> script -> code) and schedule."""
    chain, job = _chain(objects, edges, pid)
    return {"id": pid, "type": PRODUCER_TYPE.get(objects[pid]["kind"], "other"),
            "repo": objects[pid]["repo"], "file": objects[pid]["path"], "chain": chain,
            "schedule": {"job": job["name"] if job else None, "waits": job["dependencies"] if job else []}}


def make_record(t: str, info: dict, tables: dict, objects: dict, edges: list[dict], ddl: dict,
                commits: dict, usage: dict, table_overrides: dict | None = None) -> dict:
    name = t.removeprefix("table:")
    prio = ["stored_procedure", "bteq", "sql_script", "infa_mapping", "view", "manual"]
    prods = sorted(info["producers"], key=lambda p: (prio.index(objects[p]["kind"]) if objects[p]["kind"] in prio else 9, p))
    main = objects[prods[0]]
    chain, job = _chain(objects, edges, main["id"])
    # what the table is built from: every producer's statements that write it (not only the main one)
    read_set: set[str] = set()
    for pid in prods:
        obj = objects[pid]
        sts = [s for s in obj.get("statements", []) if s.get("target") and _t(s["target"]) == t]
        if sts:
            read_set |= {_t(x) for s in sts for x in s.get("resolved_sources", s.get("sources", []))}
        else:
            read_set |= {_t(x) for x in obj.get("reads", [])}
    reads = sorted(read_set - {t})
    o = (table_overrides or {}).get(name) or {}
    reads = sorted((set(reads) | {_t(r) for r in o.get("add_reads", []) or []})
                   - {_t(r) for r in o.get("remove_reads", []) or []})

    upstream, todo, seen = [], list(reads), set()
    while todo:
        n = todo.pop()
        if n in seen or n == t:
            continue
        seen.add(n)
        ti = tables.get(n, {"level": 0, "producers": [], "flags": ["unknown"]})
        upstream.append({"node": n, "level": ti["level"], "producers": ti["producers"], "flags": ti["flags"]})
        for p in ti["producers"]:
            todo.extend(_t(r) for r in objects.get(p, {}).get("reads", []))
    upstream.sort(key=lambda u: (-u["level"], u["node"]))

    runtime_edges = [{"via": f"{e['repo']}:{e['path']}", "to": e["to"].replace("external:airflow:", "airflow:")}
                     for e in edges if e["kind"] == "replicated_by" and e["from"] == t]
    repos_used = sorted({objects[p]["repo"] for p in prods} |
                        {c.split(":", 1)[0] for c in chain if ":" in c and not c.startswith(("proc:", "infa:"))})
    cols = ddl.get(name, {})
    producer = {"id": main["id"], "type": PRODUCER_TYPE.get(main["kind"], "other"), "file": main["path"], "repo": main["repo"],
                "name": main["name"], "lines": main.get("lines", 0), "chain": chain}
    if main["kind"] == "infa_mapping":
        producer.update({"start": main["start"], "end": main["end"]})
    rec = {
        "object_id": t,
        "source_refs": {r: f"HEAD@{commits[r]}" for r in repos_used if r in commits},
        "producer": producer,
        "other_producers": [other_producer(objects, edges, p) for p in prods[1:]],
        # every producer's code, each entry tagged with the producer it belongs to
        "statements": [{**{k: v for k, v in s.items() if k != "resolved_sources" and not k.startswith("_")},
                        "producer": pid}
                       for pid in prods for s in objects[pid].get("statements", [])],
        "transformations": [{**tr, "producer": pid}
                            for pid in prods for tr in objects[pid].get("transformations", [])],
        "schedule": {"job": job["name"] if job else None, "waits": job["dependencies"] if job else []},
        "reads": reads,
        "writes": [t],
        "runtime_edges": runtime_edges,
        "columns": cols,
        "source_columns": {r.removeprefix("table:"): ddl.get(r.removeprefix("table:"), {}) for r in reads if r.startswith("table:")},
        "pii": sorted(c for c in cols if PII_PATTERNS.search(c)),
        "level": info["level"],
        "flags": info["flags"],
        "consumers": info["consumers"] + info["replicated_by"],
        "upstream": upstream,
        "mapping": column_mapping([objects[p] for p in prods], name, ddl),
    }
    kinds = {r["kind"] for r in rec["mapping"]["columns"]}
    for kind, flag in (("unresolved", "mapping_unresolved"), ("not_loaded", "columns_not_loaded")):
        if kind in kinds and flag not in rec["flags"]:
            rec["flags"] = rec["flags"] + [flag]
            info["flags"].append(flag)
    if o:
        rec["pii"] = sorted(set(rec["pii"]) | set(o.get("add_pii", []) or []))
        rec["overrides_applied"] = [{k: o[k] for k in sorted(o) if k not in ("author", "reason")}
                                    | {"author": o["author"], "reason": o["reason"]}]
    if name.upper() in usage:
        rec["usage_90d"] = {"teradata_direct_users": usage[name.upper()]}
    return rec


def record_hash(rec: dict) -> str:
    """Content hash that ignores commit ids, so an unrelated commit does not look like a change."""
    return hash_json({k: v for k, v in rec.items() if k not in ("source_refs", "input_hash")})


# ----------------------------------------------------------------------------------- 7 diff
def diff(old: dict | None, new: dict, old_hashes: dict, new_hashes: dict) -> dict:
    if not old:
        return {"first_scan": True, "tables": len(new["tables"]), "edges": len(new["edges"])}
    k = lambda e: f"{e['kind']}: {e['from']} -> {e['to']}"
    oe, ne = {k(e) for e in old["edges"]}, {k(e) for e in new["edges"]}
    ot, nt = old["tables"], new["tables"]
    return {
        "first_scan": False,
        "added_edges": sorted(ne - oe),
        "removed_edges": sorted(oe - ne),
        "new_tables": sorted(set(nt) - set(ot)),
        "removed_tables": sorted(set(ot) - set(nt)),
        "level_changes": {t: [ot[t]["level"], nt[t]["level"]] for t in sorted(set(ot) & set(nt))
                          if ot[t]["level"] != nt[t]["level"]},
        "flag_changes": {t: {"added": sorted(set(nt[t]["flags"]) - set(ot[t]["flags"])),
                             "removed": sorted(set(ot[t]["flags"]) - set(nt[t]["flags"]))}
                         for t in sorted(set(ot) & set(nt)) if set(ot[t]["flags"]) != set(nt[t]["flags"])},
        "changed_records": sorted(t for t in new_hashes if old_hashes.get(t) and old_hashes[t] != new_hashes[t]),
        "new_records": sorted(t for t in new_hashes if t not in old_hashes),
    }


# ----------------------------------------------------------------------------------- overrides
OVERRIDE_KEYS = {"sources", "edges", "tables"}
TABLE_KEYS = {"add_reads", "remove_reads", "add_pii", "author", "reason"}


class OverrideError(ValueError):
    pass


def load_overrides(path: Path) -> dict:
    """overrides/overrides.yaml: the one place people correct what the scan cannot see in the code.

      sources: [{table, author, reason}]                tables confirmed as true sources
      edges:   [{producer, writes, reads, author, reason}]   loaders outside the scanned code
      tables:  {SCHEMA.T: {add_reads, remove_reads, add_pii, author, reason}}   one table's facts

    Every edge and table entry needs author and reason; anything else is refused."""
    if not path.exists():
        return {}
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    return check_overrides(data, str(path))


def check_overrides(data: dict, where: str = "overrides") -> dict:
    problems = [f"unknown section '{k}'" for k in data if k not in OVERRIDE_KEYS]
    for i, x in enumerate(data.get("sources") or []):
        if not isinstance(x, dict):
            problems.append(f"sources[{i}]: write it as {{table, author, reason}}")
            continue
        for k in ("table", "author", "reason"):
            if not x.get(k):
                problems.append(f"sources[{i}]: '{k}' is required")
    for i, e in enumerate(data.get("edges") or []):
        for k in ("producer", "writes", "author", "reason"):
            if not e.get(k):
                problems.append(f"edges[{i}]: '{k}' is required")
    for t, o in (data.get("tables") or {}).items():
        if not re.match(r"^[A-Za-z0-9_]+\.[A-Za-z0-9_]+$", t):
            problems.append(f"tables: '{t}' is not SCHEMA.TABLE")
        o = o or {}
        problems += [f"tables.{t}: unknown key '{k}'" for k in o if k not in TABLE_KEYS]
        problems += [f"tables.{t}: '{k}' is required" for k in ("author", "reason") if not o.get(k)]
    if problems:
        raise OverrideError(f"{where} refused:\n  " + "\n  ".join(problems))
    return data


# ----------------------------------------------------------------------------------- run
def run(cfg: dict, base: Path, estate_dir: Path, records_dir: Path,
        columns_csv: Path | None = None, usage_csv: Path | None = None, dbql_csv: Path | None = None,
        write: bool = True, overrides_data: dict | None = None) -> dict:
    repos = repos_to_scan(cfg, base)
    if not repos:
        raise ValueError("no repositories to scan: add them under 'repos' in config.yaml")
    overrides = (check_overrides(overrides_data) if overrides_data is not None
                 else load_overrides(base / "overrides" / "overrides.yaml"))

    files = [f for r in repos for f in inventory(r)]
    commits = {r["name"]: git_commit(r["path"]) for r in repos}
    objects, ddl, _ = parse_all(files)
    if columns_csv:
        apply_columns_csv(ddl, columns_csv)
    usage = {}
    if usage_csv and usage_csv.exists():
        with usage_csv.open(encoding="utf-8") as f:
            usage = {r["table_name"].upper(): int(r["direct_users"]) for r in csv.DictReader(f)}
    dbql = None
    if dbql_csv and dbql_csv.exists():
        with dbql_csv.open(encoding="utf-8") as f:
            dbql = {r["table_name"].strip().upper() for r in csv.DictReader(f)}

    _MAP_CACHE.clear()
    edges = build_graph(objects, overrides)
    tables = resolve_tables(objects, edges, ddl, overrides, dbql)

    records = {}
    for t, info in tables.items():
        if t.startswith("table:") and info["producers"] and "control_table" not in info["flags"]:
            records[t.removeprefix("table:")] = make_record(t, info, tables, objects, edges, ddl, commits, usage,
                                                            overrides.get("tables") or {})
    new_hashes = {t: record_hash(r) for t, r in records.items()}
    col_lineage = lineage.build(records, tables)

    graph = {
        "repos": commits,
        "objects": {oid: {k: o.get(k) for k in ("kind", "repo", "path", "name", "start", "end", "lines",
                                                "writes", "reads", "calls", "unparsed", "dynamic_sql")
                          if o.get(k) not in (None, [], "")}
                    for oid, o in sorted(objects.items())},
        "edges": edges,
        "tables": tables,
    }
    old_graph = old_hashes = None
    if (estate_dir / "graph.json").exists():
        old_graph = json.loads((estate_dir / "graph.json").read_text(encoding="utf-8"))
    old_hashes = json.loads((estate_dir / "record_hashes.json").read_text(encoding="utf-8")) \
        if (estate_dir / "record_hashes.json").exists() else {}
    d = diff(old_graph, graph, old_hashes, new_hashes)

    if write:
        estate_dir.mkdir(parents=True, exist_ok=True)
        with (estate_dir / "inventory.csv").open("w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["repo", "path", "kind", "objects", "statements", "unparsed", "error"])
            for r in files:
                w.writerow([r["repo"], r["path"], r["kind"], r.get("objects", 0), r.get("statements", 0),
                            r.get("unparsed", 0), r.get("error", "")])
        with (estate_dir / "tables.csv").open("w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["table", "level", "producers", "consumers", "flags"])
            for t, i in sorted(tables.items(), key=lambda x: (x[1]["level"], x[0])):
                w.writerow([t, i["level"], ";".join(i["producers"]), len(i["consumers"]) + len(i["replicated_by"]),
                            ";".join(i["flags"])])
        (estate_dir / "graph.json").write_text(json.dumps(graph, indent=2) + "\n", encoding="utf-8")
        (estate_dir / "record_hashes.json").write_text(json.dumps(new_hashes, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        (estate_dir / "scan_diff.json").write_text(json.dumps(d, indent=2) + "\n", encoding="utf-8")
        all_rows = []
        for t, rec in records.items():
            (records_dir / t).mkdir(parents=True, exist_ok=True)
            (records_dir / t / "scan.json").write_text(json.dumps(rec, indent=2) + "\n", encoding="utf-8")
            prod = objects[rec["producer"]["id"]]
            rows = mapping_rows_for_csv(rec["mapping"], t, prod)
            all_rows += rows
            with (records_dir / t / "mapping.csv").open("w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=MAPPING_FIELDS)
                w.writeheader()
                w.writerows(rows)
        with (estate_dir / "mapping.csv").open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=MAPPING_FIELDS)
            w.writeheader()
            w.writerows(all_rows)
        all_lin = []
        for t, rows in col_lineage.items():
            all_lin += rows
            with (records_dir / t / "column_lineage.csv").open("w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=lineage.FIELDS)
                w.writeheader()
                w.writerows(rows)
        with (estate_dir / "column_lineage.csv").open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=lineage.FIELDS)
            w.writeheader()
            w.writerows(all_lin)

    return {"files": files, "objects": objects, "edges": edges, "tables": tables, "records": records,
            "column_lineage": col_lineage,
            "diff": d, "commits": commits, "hashes": new_hashes}
