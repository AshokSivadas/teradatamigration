"""mig - the coordinator for the Teradata-to-PySpark migration accelerator.

The coordinator is ordinary software, not AI. It:
  * runs each step only when the table has reached the step before it,
  * validates and records what agents write (agents only write files),
  * refuses to convert anything without an approval of the CURRENT analysis,
  * keeps a full, insert-only history of every decision.

Usage (from the repository root):
  python -m mig init
  python -m mig scan [--table T] [--as <user>]            # whole estate: graph, levels, flags, records
  python -m mig register <TABLE> [<TABLE> ...] [--wave 1]   # in Claude Code: /register
  python -m mig correct <TABLE> <action> [values] --reason "..." [--apply]   # in Claude Code: /correct
  python -m mig plan                                       # propose waves -> estate/wave_plan.csv
  python -m mig pending [--as <person>]                    # what is waiting on people  (/pending)
  python -m mig analyse <TABLE> [--note "..."]        # prepares the task; run /analyse in Claude Code
  python -m mig record-analysis <TABLE>                # validates and records the agent's analysis.json
  python -m mig approve <TABLE> --as <user> [--reason "..."]
  python -m mig reject  <TABLE> --as <user> --reason "..."
  python -m mig override <TABLE> <changes> [--as <you> --reason "..." --apply]   # analysis; in Claude Code: /override
  python -m mig convert <TABLE>                        # gate check; run /convert in Claude Code
  python -m mig record-conversion <TABLE>
  python -m mig record-review <TABLE> --as <user>
  python -m mig validation <TABLE>                     # draft + check records/<TABLE>/validation.yaml
  python -m mig approve-validation <TABLE> --as <owner> [--reason "..."]   # human-only
  python -m mig export <TABLE> --run-date YYYY-MM-DD   # Teradata -> Parquet; TD_HOST/TD_USER/TD_PASSWORD from env
  python -m mig export <TABLE> --run-date YYYY-MM-DD --from-file <csv>   # a file baseline, marked as not Teradata
  python -m mig load-inputs --from <folder> [--on aws]   # <SCHEMA.TABLE>.csv files as input tables
  python -m mig run <TABLE> --run-date YYYY-MM-DD [--param batch_id=101] [--on aws]
  python -m mig reconcile <TABLE> --run-date YYYY-MM-DD [--new <PySpark output>] [--old <export>]
  python -m mig status [--wave N]
  python -m mig history <TABLE>
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path

import yaml
from jsonschema import Draft202012Validator

from . import evidence
from .hashing import hash_file, hash_json
from .state import GateError, State

SCHEMAS = Path(__file__).resolve().parent.parent / "schemas"


# ---------------------------------------------------------------- helpers
# Paths are relative to the folder the command is run from (the repository root).
def _root() -> Path: return Path.cwd()
def _config_file() -> Path: return _root() / "config.yaml"
def _records() -> Path: return _root() / "records"
def _output() -> Path: return _root() / "output" / "pyspark"


def load_config() -> dict:
    if _config_file().exists():
        return yaml.safe_load(_config_file().read_text(encoding="utf-8")) or {}
    return {}


def state() -> State:
    cfg = load_config()
    return State(_root() / cfg.get("state_db", "state.db"))


def table_dir(table: str) -> Path:
    return _records() / table


def validate(record: dict, schema_name: str) -> list[str]:
    schema = json.loads((SCHEMAS / schema_name).read_text(encoding="utf-8"))
    v = Draft202012Validator(schema)
    return [f"{'/'.join(map(str, e.path)) or '(root)'}: {e.message}" for e in v.iter_errors(record)]


def save_with_history(path: Path, record: dict) -> None:
    """Write a record; keep every earlier version under history/."""
    if path.exists():
        hist = path.parent / "history"
        hist.mkdir(exist_ok=True)
        n = len(list(hist.glob(f"{path.stem}-*.json"))) + 1
        shutil.copy(path, hist / f"{path.stem}-{n:03d}.json")
    path.write_text(json.dumps(record, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def fail(msg: str) -> None:
    print(f"REFUSED: {msg}", file=sys.stderr)
    sys.exit(2)


# ---------------------------------------------------------------- commands
def cmd_init(args) -> None:
    cfg = load_config()
    s = state()
    for domain, approver in (cfg.get("owners") or {}).items():
        s.set_owner(domain, approver)
    _records().mkdir(exist_ok=True)
    _output().mkdir(parents=True, exist_ok=True)
    print(f"State ready; {len(cfg.get('owners') or {})} owner mapping(s) loaded.")


def content_hash(record: dict) -> str:
    """Hash of a discovery record without commit ids, so an unrelated commit is not a change."""
    return hash_json({k: v for k, v in record.items() if k not in ("source_refs", "input_hash")})


def register(src: Path, wave: int | None = None) -> str:
    """Validate a scan record and make it the table's discovery.json. Returns a one-line result.
    Corrections are not applied here: /scan has already applied overrides/overrides.yaml.
    A changed record moves the table back to 'discovered': its analysis and approval no longer apply."""
    record = json.loads(src.read_text(encoding="utf-8"))
    problems = validate(record, "discovery.schema.json")
    if problems:
        fail("discovery record invalid:\n  " + "\n  ".join(problems)
             + "\nFix the scanner or overrides/overrides.yaml and run /scan again; never edit scan.json by hand.")
    table = record["object_id"].removeprefix("table:")
    record.pop("input_hash", None)
    record["input_hash"] = content_hash(record)
    d = table_dir(table)
    d.mkdir(parents=True, exist_ok=True)
    target = d / "discovery.json"
    old_hash = None
    if target.exists():
        old_hash = json.loads(target.read_text(encoding="utf-8")).get("input_hash")
    if old_hash == record["input_hash"]:
        s = state()
        if s.stage(table) is None:
            # same record, but this state.db has never seen the table (a fresh clone): enter it in the workflow
            s.set_stage(table, "discovered", wave=wave)
            return f"{table}: registered at stage 'discovered' (record unchanged; new to this state database)."
        if wave is not None:
            s.set_stage(table, s.stage(table), wave=wave)   # wave only; the stage stays
            return f"{table}: unchanged since last registration; wave set to {wave}."
        return f"{table}: unchanged since last registration."
    if src.resolve() != target.resolve() or old_hash is not None:
        save_with_history(target, record)
    else:
        target.write_text(json.dumps(record, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    s = state()
    s.set_stage(table, "discovered", wave=wave)
    note = " (changed: earlier analysis and approval no longer apply)" if old_hash else ""
    return f"{table}: registered at stage 'discovered'{note}."


def cmd_register(args) -> None:
    """Register one or more tables. Each argument is a table name (SCHEMA.TABLE, read from
    records/<TABLE>/scan.json) or the path of a record file."""
    for item in args.tables:
        src = Path(item) if item.endswith(".json") else _records() / item / "scan.json"
        if not src.exists():
            fail(f"{src} not found: run /scan first"
                 + ("" if item.endswith(".json") else " (or the table has no producer: see estate/tables.csv)"))
        print(register(src, args.wave))
        rec = json.loads(src.read_text(encoding="utf-8"))
        if rec.get("flags"):
            print(f"  flags for analyse to address: {', '.join(rec['flags'])}")


def cmd_plan(args) -> None:
    from . import plan
    graph = _root() / "estate" / "graph.json"
    if not graph.exists():
        fail("no scan yet: run `python -m mig scan` first")
    rows = plan.propose(json.loads(graph.read_text(encoding="utf-8")), _records())
    out = _root() / "estate" / "wave_plan.csv"
    plan.write(rows, out)
    waves: dict[str, list[str]] = {}
    for r in rows:
        waves.setdefault(r["proposed_wave"], []).append(r["table"] + (f"  [{r['attention']}]" if r["attention"] else ""))
    for w in sorted(waves, key=lambda x: (not x.isdigit(), int(x) if x.isdigit() else 0)):
        print(f"Wave {w}:" if w.isdigit() else f"{w}:")
        for t in waves[w]:
            print(f"  {t}")
    print(f"Proposal written to {out.relative_to(_root())}. People decide; register with --wave N.")


def cmd_correct(args) -> None:
    from . import correct as c
    path = _root() / "overrides" / "overrides.yaml"
    data = c.load(path)
    if args.list:
        print(yaml.safe_dump({k: data[k] for k in ("sources", "edges", "tables")}, sort_keys=False) or "(none)")
        return
    if not args.table or not args.action:
        fail("usage: mig correct <TABLE> <action> [values] --reason \"...\" [--apply]   (or --list)")
    graph = _root() / "estate" / "graph.json"
    estate = json.loads(graph.read_text(encoding="utf-8")) if graph.exists() else {}
    if not estate:
        fail("no scan yet: run `python -m mig scan` first")
    who = c.author(args.user)
    try:
        new, notes = c.apply_change(data, args.table, args.action, args.values, args.reason or "", who,
                                    args.reads, estate)
    except c.CorrectionError as e:
        fail(str(e))
    print(f"Correction by {who}: {args.table.upper()} {args.action} {' '.join(args.values)}")
    print(f"  reason: {args.reason}")
    for n in notes:
        print(f"  note: {n}")
    registered = {row["object_id"]: row["stage"] for row in state().all_status()}
    print("Impact (compared with the last scan):")
    c.print_impact(c.impact(load_config(), _root(), new, registered))
    if not args.apply:
        print("Nothing written. Run the same command with --apply to record it.")
        return
    c.save(path, new)
    bar = "=" * 78
    print(f"Written to {path.relative_to(_root())}.")
    print(bar)
    print("ACTION NEEDED - CODE OWNER REVIEW: this correction is not reviewed yet.")
    print(f"  Why: corrections change what every downstream table is built from; {who} wrote it,")
    print("       a code owner of overrides/ (.github/CODEOWNERS) must review it")
    print("  Then: python -m mig scan --as <you>; commit overrides/overrides.yaml on a branch; open a pull request")
    print(bar)


def cmd_scan(args) -> None:
    import getpass
    from .scanner.estate import run
    try:
        r = run(load_config(), _root(), _root() / "estate", _records(),
                args.columns_csv, args.usage_csv, args.dbql_csv)
    except ValueError as e:              # includes a refused overrides file
        fail(str(e))
    tables, d = r["tables"], r["diff"]
    s = state()
    registered = {row["object_id"]: row["stage"] for row in s.all_status()}

    # Tables already in the workflow whose record changed go back to 'discovered'.
    reset = []
    for t in sorted(r["records"]):
        if t in registered:
            msg = register(_records() / t / "scan.json")
            if "changed" in msg:
                reset.append((t, registered[t]))
    s.add_scan(args.user or getpass.getuser(), r["commits"], len(tables), len(r["records"]),
               d.get("changed_records", []))

    unparsed = sum(f.get("unparsed", 0) for f in r["files"])
    print(f"Scanned {len(r['commits'])} repo(s): " + ", ".join(f"{k}@{v}" for k, v in r["commits"].items()))
    print(f"Files {len(r['files'])} | objects {len(r['objects'])} | edges {len(r['edges'])} | "
          f"tables {len(tables)} | records {len(r['records'])} | unparsed statements {unparsed}")
    levels: dict[int, int] = {}
    for i in tables.values():
        levels[i["level"]] = levels.get(i["level"], 0) + 1
    print("Levels: " + ", ".join(f"L{k}={v}" for k, v in sorted(levels.items())))
    flagged = {t: i["flags"] for t, i in tables.items() if i["flags"]}
    for t, f in sorted(flagged.items(), key=lambda x: (tables[x[0]]["level"], x[0])):
        print(f"  L{tables[t]['level']} {t}: {', '.join(f)}")
    if d.get("first_scan"):
        print("First scan: no previous scan to compare.")
    else:
        for key in ("added_edges", "removed_edges", "new_tables", "removed_tables", "changed_records"):
            if d.get(key):
                print(f"{key.replace('_', ' ').capitalize()}: {len(d[key])}")
                for x in d[key][:20]:
                    print(f"  {x}")
        for t, (a, b) in d.get("level_changes", {}).items():
            print(f"Level changed: {t} L{a} -> L{b}")
        if not any(d.get(k) for k in ("added_edges", "removed_edges", "new_tables", "removed_tables",
                                      "changed_records", "level_changes")):
            print("No changes since the previous scan.")
    for t, old_stage in reset:
        if old_stage == "discovered":
            print(f"Re-registered: {t}'s record changed; it was not analysed yet, so nothing needs approving again.")
        else:
            print(f"RE-APPROVAL NEEDED: {t} was at '{old_stage}'; its record changed, so it is back at 'discovered'.")
    gone_back = [(t, st) for t, st in reset if st != "discovered"]
    if gone_back:
        bar = "=" * 78
        print(bar)
        print(f"ACTION NEEDED - RE-APPROVAL: {len(gone_back)} table(s) changed after analysis or approval.")
        print("  Why: the code or an override changed what the scan reads, so earlier decisions no longer apply")
        for t, st in gone_back:
            print(f"  {t} (was {st}): /analyse {t}, then its owner {state().owner_of(t) or '(none mapped)'} approves again")
        print(bar)
    if args.table:
        t = f"table:{args.table}"
        rec = r["records"].get(args.table)
        if rec is None:
            fail(f"{args.table}: no producer found in the scanned repositories"
                 + (f" (flags: {', '.join(tables[t]['flags'])})" if t in tables else " (table not seen at all)"))
        print(f"\n{args.table}  level {rec['level']}  producer {rec['producer']['type']} "
              f"{rec['producer']['repo']}:{rec['producer']['file']}")
        print("  chain: " + " -> ".join(rec["producer"]["chain"]))
        print("  upstream, by level:")
        for u in rec["upstream"]:
            print(f"  {'  ' * (rec['level'] - u['level'])}L{u['level']} {u['node']}"
                  + (f"  [{', '.join(u['flags'])}]" if u["flags"] else ""))
        kinds: dict[str, int] = {}
        for c in rec["mapping"]["columns"]:
            kinds[c["kind"]] = kinds.get(c["kind"], 0) + 1
        print("  mapping: " + ", ".join(f"{k} {v}" for k, v in sorted(kinds.items()))
              + f"  ({len(rec['mapping']['table_context'])} table-level joins and filters)")
        origins: dict[str, int] = {}
        for x in r["column_lineage"].get(args.table, []):
            origins[x["origin_kind"]] = origins.get(x["origin_kind"], 0) + 1
        print("  column lineage paths: " + ", ".join(f"{k} {v}" for k, v in sorted(origins.items())))
        print(f"  files: {_records() / args.table}/scan.json, mapping.csv, column_lineage.csv")
    print("Outputs: estate/inventory.csv, tables.csv, mapping.csv, column_lineage.csv, graph.json, scan_diff.json; "
          "records/<TABLE>/scan.json, mapping.csv, column_lineage.csv")


def cmd_analyse(args) -> None:
    from . import analysis
    s = state()
    try:
        s.require_stage(args.table, ["discovered", "analysed"])
    except GateError as e:
        fail(str(e))
    d = table_dir(args.table)
    current = d / "analysis.json"
    if current.exists() and json.loads(current.read_text(encoding="utf-8")).get("authored_by") == "human":
        fail("the current analysis was overridden by a person and is locked; "
             "use 'override' to change it, or delete the override deliberately")
    disc = json.loads((d / "discovery.json").read_text(encoding="utf-8"))
    task = analysis.build_task(args.table, disc, str(d / "discovery.json"), str(current), args.note or [])
    (d / "task_analyse.json").write_text(json.dumps(task, indent=2) + "\n", encoding="utf-8")
    print(f"Task prepared: {len(task['producers'])} producer(s), {task['mapping_rows']} mapping rows, "
          f"{len(task['flags'])} flag(s) to answer.")
    print(f"In Claude Code: /analyse {args.table}   (or the designer agent, then record-analysis)")


def cmd_record_analysis(args) -> None:
    from . import analysis
    s = state()
    try:
        s.require_stage(args.table, ["discovered", "analysed"])
    except GateError as e:
        fail(str(e))
    d = table_dir(args.table)
    path = d / "analysis.json"
    if not path.exists():
        fail(f"{path} not found; the agent has not written it yet")
    a = json.loads(path.read_text(encoding="utf-8"))
    problems = validate(a, "analysis.schema.json")
    if not problems:
        disc = json.loads((d / "discovery.json").read_text(encoding="utf-8"))
        problems = analysis.check(a, disc, args.table, load_config().get("repos") or {})
    if problems:
        fail("analysis rejected:\n  " + "\n  ".join(problems))
    h = hash_file(path)
    s.add_decision(args.table, h, "proposed", actor="designer-agent", actor_role="agent",
                   disposition=a["disposition"])
    s.set_stage(args.table, "analysed")
    verdicts: dict[str, int] = {}
    for r in a["mapping_review"]:
        verdicts[r["verdict"]] = verdicts.get(r["verdict"], 0) + 1
    print(f"{args.table}: analysis recorded ({a['disposition']}, {a['approach']}, confidence {a['confidence']}).")
    print("  mapping: " + ", ".join(f"{k} {v}" for k, v in sorted(verdicts.items()))
          + f" | flags decided: {len(a['flag_decisions'])} | gaps: {len(a['gaps'])}")
    print_action_needed(args.table, a, s.owner_of(args.table), table_dir(args.table) / "analysis.json")


def print_action_needed(table: str, a: dict, owner: str | None, path: Path) -> None:
    """The closing block of the analyse step: who must act now, on what, and how."""
    owner = owner or "NO OWNER MAPPED (add the domain to owners in config.yaml, then mig init)"
    bar = "=" * 78
    print(bar)
    if a["needs_human"]:
        print(f"ACTION NEEDED - HUMAN REVIEW: {owner} must review this analysis before approving.")
        why = []
        if a["gaps"]:
            why.append(f"{len(a['gaps'])} gap(s)")
        if a["confidence"] < 0.8:
            why.append(f"confidence {a['confidence']} (below 0.8)")
        unresolved = [r["target_column"] for r in a["mapping_review"] if r["verdict"] == "unresolved"]
        if unresolved:
            why.append(f"{len(unresolved)} unresolved column(s): {', '.join(unresolved)}")
        print("  Why: " + ", ".join(why))
    else:
        print(f"ACTION NEEDED - APPROVAL: {owner} must approve or reject this analysis.")
    corrected = [r["target_column"] for r in a["mapping_review"] if r["verdict"] == "corrected"]
    if corrected:
        print(f"  Mappings the designer corrected: {', '.join(corrected)}")
    print("  Producers: " + "; ".join(f"{p['producer'].split(':')[-1]} -> {p['action']}"
                                      + (f" ({p['job']})" if p.get("job") else "") for p in a["producers"]))
    for f in a["flag_decisions"]:
        print(f"  Flag {f['flag']}: {f['decision'][:110]}{'...' if len(f['decision']) > 110 else ''}")
    if a["gaps"]:
        print("  Gaps to check:")
        for i, g in enumerate(a["gaps"][:5], 1):
            print(f"    {i}. {g[:110]}{'...' if len(g) > 110 else ''}")
        if len(a["gaps"]) > 5:
            print(f"    ... and {len(a['gaps']) - 5} more in {path}")
    print(f"  Read: {path}")
    print(f"  Then, in your own terminal: python -m mig approve {table} --as {owner.split()[0]}")
    print(f"                          or python -m mig reject {table} --as {owner.split()[0]} --reason \"...\"")
    print(bar)


def _owner_check(s: State, table: str, user: str) -> None:
    owner = s.owner_of(table)
    if owner is None:
        fail(f"no owner mapped for domain of {table}; add it to config.yaml and run init")
    if user != owner:
        fail(f"{user} is not the owner of {table}; only {owner} can decide")


def cmd_decide(args, status: str) -> None:
    s = state()
    try:
        s.require_stage(args.table, ["analysed"])
    except GateError as e:
        fail(str(e))
    _owner_check(s, args.table, args.user)
    path = table_dir(args.table) / "analysis.json"
    a = json.loads(path.read_text(encoding="utf-8"))
    h = hash_file(path)
    s.add_decision(args.table, h, status, actor=args.user, actor_role="owner",
                   disposition=a["disposition"], reason=args.reason)
    if status == "approved":
        s.set_stage(args.table, "approved")
    print(f"{args.table}: {status} by {args.user} for analysis {h[:19]}...")


def cmd_override(args) -> None:
    """A person changes the analysis. Preview unless --apply; the result must pass the analysis gate."""
    from . import analysis, override
    s = state()
    try:
        s.require_stage(args.table, ["analysed", "approved"])
    except GateError as e:
        fail(str(e))
    d = table_dir(args.table)
    path = d / "analysis.json"
    a = json.loads(path.read_text(encoding="utf-8"))
    try:
        new, changes = override.apply(a, args.changes)
    except override.OverrideError as e:
        fail(str(e))
    problems = validate(new, "analysis.schema.json")
    if not problems:
        disc = json.loads((d / "discovery.json").read_text(encoding="utf-8"))
        problems = analysis.check(new, disc, args.table, load_config().get("repos") or {})
    print(f"Override of {args.table} analysis ({'apply' if args.apply else 'preview'}):")
    for c in changes:
        print(f"  {c}")
    if problems:
        fail("the changed analysis would be refused:\n  " + "\n  ".join(problems))
    print("  The changed analysis passes every record-analysis check.")
    if new["disposition"] != a["disposition"]:
        print(f"  Disposition changes {a['disposition']} -> {new['disposition']}: what /convert builds changes too.")
    if not args.apply:
        print("Nothing written. A person runs the same command with --as <you> --reason \"...\" --apply.")
        return
    if not args.user or not args.reason or len(args.reason.strip()) < 10:
        fail("--apply needs --as <you> and a --reason of at least a few words")
    save_with_history(path, new)
    h = hash_file(path)
    role = "owner" if args.user == s.owner_of(args.table) else "engineer"
    s.add_decision(args.table, h, "overridden", actor=args.user, actor_role=role,
                   disposition=new["disposition"], reason=f"{args.reason} | changes: " + "; ".join(changes))
    s.set_stage(args.table, "analysed")
    print(f"{args.table}: analysis overridden by {args.user}; locked as human-made (the designer will not "
          "overwrite it). The owner must approve this version.")


def cmd_convert(args) -> None:
    from . import conversion
    s = state()
    try:
        s.require_stage(args.table, ["approved", "converted"])   # converted: a fix after review
        path = table_dir(args.table) / "analysis.json"
        s.require_approval(args.table, hash_file(path))
    except GateError as e:
        fail(str(e))
    d = table_dir(args.table)
    a = json.loads(path.read_text(encoding="utf-8"))
    disc = json.loads((d / "discovery.json").read_text(encoding="utf-8"))
    if a["disposition"] != "REPLACE":
        fail(f"the approved disposition is {a['disposition']}: there is nothing to convert")
    out = _output() / args.table
    human = (out / ".human_edited").exists()
    task = conversion.build_task(args.table, disc, a, hash_file(path), str(out), human)
    if not task["jobs"]:
        fail("the approved analysis converts no producer (no producer has action convert or merge_into_job)")
    (d / "task_convert.json").write_text(json.dumps(task, indent=2) + "\n", encoding="utf-8")
    print(f"Task prepared: {len(task['jobs'])} job(s) ({', '.join(j['job'] for j in task['jobs'])}), "
          f"{len(task['items_to_cover'])} gap(s) and flag(s) to cover with tests.")
    if human:
        print("Note: a person has edited this code; the agent must write proposed_changes.md, not overwrite.")
    print(f"In Claude Code: /convert {args.table}   (or the converter agent, then record-conversion)")


def cmd_record_conversion(args) -> None:
    from . import conversion
    s = state()
    try:
        s.require_stage(args.table, ["approved", "converted"])   # converted: a fix after review
        s.require_approval(args.table, hash_file(table_dir(args.table) / "analysis.json"))
    except GateError as e:
        fail(str(e))
    d = table_dir(args.table)
    a = json.loads((d / "analysis.json").read_text(encoding="utf-8"))
    disc = json.loads((d / "discovery.json").read_text(encoding="utf-8"))
    out = _output() / args.table
    problems, summary = conversion.check(args.table, disc, a, out)
    if problems:
        fail("conversion rejected:\n  " + "\n  ".join(problems))
    record = {"table": args.table, "analysis_hash": hash_file(d / "analysis.json"),
              "files": conversion.fingerprint(out), "tests": summary["test_result"],
              "untested_items": summary["untested"]}
    (out / "conversion_record.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    s.set_stage(args.table, "converted")
    print(f"{args.table}: conversion recorded: {len(summary['jobs'])} job(s), {summary['tests']} test(s) "
          f"({summary['test_result'] or 'tests not run'}), {summary['items']} gap(s)/flag(s) covered"
          + (f", {len(summary['untested'])} without a test: {', '.join(summary['untested'])}" if summary["untested"] else ""))
    print(f"  Fingerprint of {len(record['files'])} file(s) saved; the review must be of exactly these files.")


def _code_unchanged(out: Path) -> None:
    """Refuse if any converter file changed after record-conversion."""
    from . import conversion
    rec_file = out / "conversion_record.json"
    if not rec_file.exists():
        fail(f"{rec_file} not found: run record-conversion first")
    recorded = json.loads(rec_file.read_text(encoding="utf-8"))["files"]
    now = conversion.fingerprint(out)
    changed = sorted(f for f in set(recorded) | set(now) if recorded.get(f) != now.get(f))
    if changed:
        fail("the code changed after record-conversion (" + ", ".join(changed[:5])
             + "); run record-conversion again so the review covers the code that will run")


def cmd_review(args) -> None:
    from . import review
    s = state()
    try:
        s.require_stage(args.table, ["converted"])
    except GateError as e:
        fail(str(e))
    out = _output() / args.table
    _code_unchanged(out)
    d = table_dir(args.table)
    a = json.loads((d / "analysis.json").read_text(encoding="utf-8"))
    disc = json.loads((d / "discovery.json").read_text(encoding="utf-8"))
    task = review.build_task(args.table, disc, a, out, str(out / "review.json"))
    (d / "task_review.json").write_text(json.dumps(task, indent=2) + "\n", encoding="utf-8")
    t = task["template"]
    print(f"Task prepared: {len(t['jobs'])} job(s), {len(t['columns'])} column(s), {len(t['context'])} "
          f"table-level join(s)/filter(s), {len(t['items'])} gap(s)/flag(s) to check.")
    print(f"In Claude Code: /review {args.table}   (or the reviewer agent, then check-review)")


def _review_problems(table: str) -> tuple[dict, list[str]]:
    from . import review
    out = _output() / table
    _code_unchanged(out)
    path = out / "review.json"
    if not path.exists():
        fail(f"{path} not found; run /review {table} first")
    r = json.loads(path.read_text(encoding="utf-8"))
    problems = validate(r, "review.schema.json")
    if not problems:
        d = table_dir(table)
        problems = review.check(r, table, json.loads((d / "discovery.json").read_text(encoding="utf-8")),
                                json.loads((d / "analysis.json").read_text(encoding="utf-8")), out,
                                load_config().get("repos") or {})
    return r, problems


def _review_summary(r: dict) -> str:
    cols = r["columns"]
    bad = [c["target_column"] for c in cols if c["verdict"] == "mismatch"]
    return (f"{len(cols) - len(bad)}/{len(cols)} columns match, "
            f"{sum(c['verdict'] == 'matches' for c in r['context'])}/{len(r['context'])} joins/filters match, "
            f"{sum(i['verdict'] == 'handled' for i in r['items'])}/{len(r['items'])} gaps/flags handled, "
            f"{len(r['mismatches'])} mismatch(es)")


def cmd_check_review(args) -> None:
    """The reviewer's own check: complete and consistent. Signs nothing off."""
    s = state()
    try:
        s.require_stage(args.table, ["converted"])
    except GateError as e:
        fail(str(e))
    r, problems = _review_problems(args.table)
    if problems:
        fail("review incomplete:\n  " + "\n  ".join(problems))
    print(f"{args.table}: review complete: {_review_summary(r)}.")
    bar = "=" * 78
    print(bar)
    if r["mismatches"]:
        print(f"ACTION NEEDED - FIX: the review found {len(r['mismatches'])} mismatch(es); the conversion must be fixed.")
        for m in r["mismatches"]:
            print(f"  [{m['severity']}] {m['where']}: expected {m['expected'][:80]}; found {m['found'][:80]}")
        print(f"  Then: /convert {args.table} with these mismatches as the note, then /review {args.table} again")
    else:
        print(f"ACTION NEEDED - REVIEW SIGN-OFF: an engineer must read output/pyspark/{args.table}/review.json "
              "and sign it off.")
        print("  Why: the reviewer agent found no mismatch; a person confirms before the parallel run")
        print(f"  Then, in your own terminal: python -m mig record-review {args.table} --as <you>")
    print(bar)


def cmd_record_review(args) -> None:
    """Human sign-off. Repeats every check of check-review and refuses any mismatch."""
    s = state()
    try:
        s.require_stage(args.table, ["converted"])
    except GateError as e:
        fail(str(e))
    r, problems = _review_problems(args.table)
    if problems:
        fail("review incomplete:\n  " + "\n  ".join(problems))
    if r["mismatches"]:
        fail(f"review found {len(r['mismatches'])} mismatch(es); fix them (/convert) and review again")
    s.set_stage(args.table, "reviewed", assignee=args.user)
    print(f"{args.table}: review signed off by {args.user} ({_review_summary(r)}). Ready for parallel run.")


def _validation_ready(s: State, table: str) -> tuple[dict, dict, str]:
    """The validation file, the discovery record and the file's hash; refuses unless approved as it is now."""
    from . import validation
    vstate, problems, h = validation.status(s, _records(), table)
    if vstate == "missing":
        fail(f"no validation file for {table}: run python -m mig validation {table}")
    if vstate == "invalid":
        fail("validation file refused:\n  " + "\n  ".join(problems))
    if vstate == "unapproved":
        fail(f"the validation file of {table} is not approved as it is now; "
             f"the owner runs python -m mig approve-validation {table} --as <owner>")
    d = table_dir(table)
    return validation.load(d / "validation.yaml"), json.loads((d / "discovery.json").read_text(encoding="utf-8")), h


def _run_date(value: str) -> str:
    from datetime import date
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError:
        fail(f"--run-date must be YYYY-MM-DD, not {value!r}")


def cmd_validation(args) -> None:
    """Draft the validation file if there is none; check it either way."""
    from . import validation
    s = state()
    try:
        s.require_stage(args.table, ["approved", "converted", "reviewed", "in_parallel_run"])
    except GateError as e:
        fail(str(e))
    d = table_dir(args.table)
    path = d / "validation.yaml"
    disc = json.loads((d / "discovery.json").read_text(encoding="utf-8"))
    if not path.exists():
        path.write_text(validation.render(validation.draft(disc)), encoding="utf-8")
        print(f"Drafted {path.relative_to(_root())} from the discovery record.")
    v = validation.load(path)
    problems = validation.check(v, disc, args.table)
    print(f"Validation file of {args.table}:")
    print(f"  keys: {', '.join(v.get('keys') or []) or '(none yet)'}")
    for e in v.get("ignore") or []:
        print(f"  ignored: {e['column']} - {e['reason']}")
    for c, a in (v.get("tolerances") or {}).items():
        print(f"  tolerance: {c} +/- {a}")
    for sg in v.get("segments") or []:
        print(f"  segment {sg['name']}: {sg['column']} starts with {sg['prefix']!r}")
    print(f"  scope: {v.get('scope') or '(whole table)'}")
    meta = disc.get("columns") or {}
    ci = sorted(c for c, m in meta.items() if m.get("casespecific") is False)
    print(f"  from discovery (not editable here): compared in lower case: {', '.join(ci) or 'none'}; "
          f"PII, never printed: {', '.join(disc.get('pii') or []) or 'none'}")
    if problems:
        print("  Problems:")
        for pr in problems:
            print(f"    - {pr}")


def cmd_approve_validation(args) -> None:
    """Human-only: the owner approves the validation file exactly as it is now."""
    from . import validation
    s = state()
    try:
        s.require_stage(args.table, ["approved", "converted", "reviewed", "in_parallel_run"])
    except GateError as e:
        fail(str(e))
    _owner_check(s, args.table, args.user)
    vstate, problems, h = validation.status(s, _records(), args.table)
    if vstate == "missing":
        fail(f"no validation file: run python -m mig validation {args.table}")
    if vstate == "invalid":
        fail("validation file refused:\n  " + "\n  ".join(problems))
    if vstate == "approved":
        fail("this exact validation file is already approved")
    s.add_decision(validation.decision_id(args.table), h, "approved", actor=args.user, actor_role="owner",
                   disposition="validation", reason=args.reason)
    print(f"{args.table}: validation file approved by {args.user} ({h[:19]}...).")


def cmd_export(args) -> None:
    """Export the Teradata table for one run date, with the approved scope. Credentials: environment only."""
    from . import export, validation
    s = state()
    try:
        s.require_stage(args.table, ["reviewed", "in_parallel_run", "reconciled"])
    except GateError as e:
        fail(str(e))
    v, disc, _ = _validation_ready(s, args.table)
    run_date = _run_date(args.run_date)
    out = Path(args.out) if args.out else _root() / "exports" / args.table / run_date / "teradata"
    try:
        from pyspark.sql import SparkSession
        if args.from_file:
            spark = SparkSession.builder.appName("mig-export").getOrCreate()
            m = export.from_file(Path(args.from_file), args.table, disc["columns"], run_date, out, spark)
        else:
            conn = export.connect_from_env()
            spark = SparkSession.builder.appName("mig-export").getOrCreate()
            m = export.export(conn, args.table, disc["columns"], validation.scope_for(v, run_date),
                              run_date, out, spark)
    except export.ExportError as e:
        fail(str(e))
    print(f"{args.table}: exported {m['row_count']} row(s) for {run_date} to {out}.")
    if m["source"] == "file":
        print(f"  Baseline from {args.from_file}: NOT a Teradata run. Every reconciliation against it says so.")


def _runs_root() -> Path:
    return _root() / "runs"


def _params(pairs: list[str]) -> dict:
    out = {}
    for kv in pairs or []:
        if "=" not in kv:
            fail(f"--param needs name=value, not {kv!r}")
        k, v = kv.split("=", 1)
        out[k.strip().lower()] = int(v) if v.strip().lstrip("-").isdigit() else v
    return out


def cmd_load_inputs(args) -> None:
    """Load CSV input tables (<SCHEMA.TABLE>.csv) as typed tables for `mig run`. For showcases and tests;
    in AWS the inputs are the tables replicated from Teradata."""
    from . import export
    src = Path(args.from_folder)
    files = sorted(f for f in src.glob("*.csv") if f.stem.count(".") == 1)
    if not files:
        fail(f"no <SCHEMA.TABLE>.csv files in {src}")
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("mig-load-inputs").getOrCreate()
    import shutil
    import tempfile
    staging = Path(tempfile.mkdtemp()) if args.on == "aws" else _runs_root()
    for f in files:
        rec = _records() / f.stem / "scan.json"
        if not rec.exists():
            fail(f"{f.name}: no scan record for {f.stem}, so its column types are unknown")
        cols = json.loads(rec.read_text(encoding="utf-8"))["columns"]
        out = staging / "tables" / f.stem
        if out.exists():
            shutil.rmtree(out)
        try:
            m = export.from_file(f, f.stem, cols, "n/a", out, spark)
        except export.ExportError as e:
            fail(str(e))
        (out / export.MANIFEST).unlink()
        print(f"  {f.stem}: {m['row_count']} row(s)")
    if args.on == "aws":
        from . import aws
        try:
            cfg = aws.settings(load_config())
            s3, _ = aws.clients(cfg)
            n = aws.upload_dir(s3, staging / "tables", cfg["bucket"], f"{cfg['prefix']}/tables")
        except aws.AwsError as e:
            fail(str(e))
        print(f"Uploaded {n} file(s) to {cfg['root']}/tables/")
    else:
        print(f"Loaded into {staging / 'tables'}")


def cmd_run(args) -> None:
    """Run the reviewed jobs of a table for one run date: the PySpark side of the parallel run."""
    from . import runner
    from .conversion import fingerprint, jobs_from_analysis
    s = state()
    try:
        s.require_stage(args.table, ["reviewed", "in_parallel_run", "reconciled"])
    except GateError as e:
        fail(str(e))
    out = _output() / args.table
    rec = json.loads((out / "conversion_record.json").read_text(encoding="utf-8"))
    if fingerprint(out) != rec["files"]:
        fail("the code changed after record-conversion and review: run /convert and /review again")
    d = table_dir(args.table)
    analysis = json.loads((d / "analysis.json").read_text(encoding="utf-8"))
    disc = json.loads((d / "discovery.json").read_text(encoding="utf-8"))
    job_files = [out / f"job_{j}.py" for j in jobs_from_analysis(analysis)]
    run_date, params = _run_date(args.run_date), _params(args.param)
    try:
        if args.on == "aws":
            from . import aws
            cfg = aws.settings(load_config())
            result = aws.run_on_glue(cfg, args.table, job_files, run_date, params, disc["columns"],
                                     Path(runner.__file__), _runs_root())
        else:
            import sys
            sys.path.insert(0, str(out))
            from pyspark.sql import SparkSession
            spark = SparkSession.builder.appName("mig-run").getOrCreate()
            result = runner.run(spark, str(_runs_root()), args.table, [f.stem for f in job_files], run_date,
                                params, disc["columns"])
    except Exception as e:  # noqa: BLE001 - runner, AWS and job errors are reported, not raised
        fail(f"run failed: {e}")
    print(f"{args.table} {run_date}: ran {', '.join(f.stem for f in job_files)} "
          f"{'on AWS Glue (' + result['glue_run_id'] + ')' if args.on == 'aws' else 'locally'}.")
    for job, n in result.get("rows_written_by_job", {}).items():
        print(f"  {job}: {n} row(s)")
    if "rows_after_run" in result:
        print(f"  {args.table} after the run: {result['rows_after_run']} row(s)")
    print(f"  Snapshot: {result['snapshot']}")
    print(f"  Next: python -m mig reconcile {args.table} --run-date {run_date}")


def cmd_reconcile(args) -> None:
    from . import export, validation
    from .reconcile import reconcile

    s = state()
    try:
        # reconciled: the parallel run goes on until the business decides the cutover
        s.require_stage(args.table, ["reviewed", "in_parallel_run", "reconciled"])
    except GateError as e:
        fail(str(e))
    v, disc, vhash = _validation_ready(s, args.table)
    run_date = _run_date(args.run_date)
    old_path = Path(args.old) if args.old else _root() / "exports" / args.table / run_date / "teradata"
    try:
        manifest = export.read_manifest(old_path)
    except export.ExportError as e:
        fail(str(e))
    if manifest["table"] != args.table or manifest["run_date"] != run_date:
        fail(f"{old_path} is the export of {manifest['table']} for {manifest['run_date']}, "
             f"not {args.table} for {run_date}")

    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("mig-reconcile").getOrCreate()
    old = spark.read.parquet(str(old_path))
    if old.count() != manifest["row_count"]:
        fail(f"{old_path} holds {old.count()} row(s) but its manifest says {manifest['row_count']}: "
             "export again")
    new_path = args.new or str(_runs_root() / "shadow" / args.table / run_date)
    if not Path(new_path).exists() and "://" not in new_path:
        fail(f"{new_path} not found: run python -m mig run {args.table} --run-date {run_date} first")
    new = spark.read.format(args.format).load(new_path)
    result = reconcile(old, new, v, disc.get("columns") or {}, disc.get("pii") or [],
                       validation.scope_for(v, run_date))
    result.update({"run_date": run_date, "validation_hash": vhash, "teradata_export": str(old_path),
                   "baseline": manifest.get("source", "teradata"), "pyspark_output": new_path})

    out_dir = _output() / args.table
    out_dir.mkdir(parents=True, exist_ok=True)
    runs_file = out_dir / "reconciliation.json"
    runs = json.loads(runs_file.read_text(encoding="utf-8")) if runs_file.exists() else []
    runs.append(result)
    runs_file.write_text(json.dumps(runs, indent=2, default=str) + "\n", encoding="utf-8")

    needed = int(load_config().get("clean_runs_required", 10))
    dates = set()
    for r in reversed(runs):     # clean runs since the last difference, on this validation file
        if not r["clean"] or r.get("validation_hash") != vhash:
            break
        dates.add(r["run_date"])
    stage = "reconciled" if len(dates) >= needed else "in_parallel_run"
    s.set_stage(args.table, stage)
    print(f"{args.table} {run_date}: {'CLEAN' if result['clean'] else 'DIFFERENCES FOUND'}. "
          f"Rows: Teradata {result['rows']['teradata']}, PySpark {result['rows']['pyspark']}. "
          f"Clean run dates in a row: {len(dates)}/{needed}. Stage: {stage}.")
    if result["baseline"] == "file":
        print(f"  Baseline: {manifest.get('file')} - a file, NOT a Teradata run.")
    from_files = len({r["run_date"] for r in runs if r.get("baseline") == "file" and r.get("run_date") in dates})
    if from_files:
        print(f"  {from_files} of the clean run dates compare with a file baseline, not with Teradata.")
    for name, sg in result["segments"].items():
        print(f"  segment {name}: {sg['rows_teradata']} vs {sg['rows_pyspark']} rows, "
              f"{sg['missing_in_pyspark']} missing, {sg['extra_in_pyspark']} extra, "
              f"{sg['rows_with_differences']} with differences")
    for reason in result["reasons"]:
        print(f"  - {reason}")
    if result["samples"]["differences"]:
        print("  Sample differences (PII shown as #hash):")
        for d in result["samples"]["differences"][:5]:
            print(f"    {d['key']} {d['column']}: Teradata {d['teradata']!r}, PySpark {d['pyspark']!r}")
    print(f"  Full result: {runs_file.relative_to(_root())}")


def _pending_items():
    from . import pending
    return pending.compute(state(), _records(), _output(), int(load_config().get("clean_runs_required", 10)))


def cmd_pending(args) -> None:
    from . import pending
    owners = set((load_config().get("owners") or {}).values())
    items = pending.for_person(_pending_items(), args.user, owners)
    if not items:
        print("Nothing is waiting" + (f" on {args.user}." if args.user else " on anyone."))
        return
    by_who: dict[str, list[dict]] = {}
    for i in items:
        by_who.setdefault(i["who"], []).append(i)
    order = sorted(by_who, key=lambda w: (w == pending.ENGINEERS, w))   # people's decisions first
    for who in order:
        rows = by_who[who]
        label = "engineers (anyone on the team)" if who == pending.ENGINEERS else who
        print(f"{label}: {len(rows)}")
        for i in sorted(rows, key=lambda i: (i["kind"] != "approval", i["kind"] != "re-approval",
                                             i["wave"] or 99, i["table"])):
            tag = {"approval": "APPROVE", "re-approval": "RE-APPROVE", "task": "do"}[i["kind"]]
            print(f"  [{tag}] {i['table']} (wave {i['wave'] or '-'}, {i['stage']} since {i['since'][:16].replace('T', ' ')} UTC): {i['action']}")
            if i["why"]:
                print(f"         {i['why']}")
            print(f"         {i['command']}")


def _footer() -> None:
    from . import pending
    print(pending.footer(_pending_items()))


def _table_blocks(tables: list[str]) -> None:
    """After a command, say for each table it moved what happens next and whether a person must act."""
    from . import pending
    items = _pending_items()
    for t in tables:
        if t.endswith(".json"):                       # register also takes a record path
            t = json.loads(Path(t).read_text(encoding="utf-8"))["object_id"].removeprefix("table:")
        for i in [i for i in items if i["table"] == t]:
            print(pending.block(i))


def cmd_status(args) -> None:
    s = state()
    rows = s.all_status(args.wave)
    if not rows:
        print("No tables registered.")
        return
    print(f"{'TABLE':50} {'STAGE':16} {'WAVE':4} ASSIGNEE")
    for r in rows:
        print(f"{r['object_id']:50} {r['stage']:16} {str(r['wave'] or ''):4} {r['assignee'] or ''}")


def cmd_history(args) -> None:
    from .validation import decision_id
    s = state()
    for d in sorted(s.history(args.table) + s.history(decision_id(args.table)), key=lambda r: r["decision_id"]):
        print(f"{d['created_at']}  {d['status']:10} {d['disposition'] or '':8} "
              f"{d['actor']} ({d['actor_role']})  {d['analysis_hash'][:19]}...  {d['reason'] or ''}")


# ---------------------------------------------------------------- entry point
def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="mig", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init").set_defaults(func=cmd_init)

    sub.add_parser("plan", help="propose migration waves (estate/wave_plan.csv)").set_defaults(func=cmd_plan)

    sp = sub.add_parser("pending", help="what is waiting on people, and on whom")
    sp.add_argument("--as", dest="user", help="only what is waiting on this person (owner name or 'engineers')")
    sp.set_defaults(func=cmd_pending)

    sp = sub.add_parser("correct", help="add a correction to overrides/overrides.yaml (preview unless --apply)")
    sp.add_argument("table", nargs="?"); sp.add_argument("action", nargs="?")
    sp.add_argument("values", nargs="*")
    sp.add_argument("--reason"); sp.add_argument("--as", dest="user")
    sp.add_argument("--reads", nargs="*", help="for loaded_by: what the loader reads")
    sp.add_argument("--apply", action="store_true"); sp.add_argument("--list", action="store_true")
    sp.set_defaults(func=cmd_correct)

    sp = sub.add_parser("scan", help="scan every repository in config.yaml")
    sp.add_argument("--table", help="also print this table's upstream scope")
    sp.add_argument("--as", dest="user")
    sp.add_argument("--columns-csv", type=Path); sp.add_argument("--usage-csv", type=Path)
    sp.add_argument("--dbql-csv", type=Path, help="tables written per DBQL (column table_name)")
    sp.set_defaults(func=cmd_scan)

    sp = sub.add_parser("register", help="put tables into the workflow at stage 'discovered'")
    sp.add_argument("tables", nargs="+", metavar="TABLE", help="SCHEMA.TABLE (or a scan.json path), one or more")
    sp.add_argument("--wave", type=int)
    sp.set_defaults(func=cmd_register)

    sp = sub.add_parser("analyse"); sp.add_argument("table"); sp.add_argument("--note", action="append")
    sp.set_defaults(func=cmd_analyse)

    sp = sub.add_parser("record-analysis"); sp.add_argument("table"); sp.set_defaults(func=cmd_record_analysis)

    for name, status in (("approve", "approved"), ("reject", "rejected")):
        sp = sub.add_parser(name); sp.add_argument("table")
        sp.add_argument("--as", dest="user", required=True,
                        help="demo only; in production the identity comes from company login")
        sp.add_argument("--reason", required=(name == "reject"))
        sp.set_defaults(func=lambda a, st=status: cmd_decide(a, st))

    sp = sub.add_parser("override", help="a person changes the analysis (preview unless --apply)")
    sp.add_argument("table"); sp.add_argument("changes", nargs="+")
    sp.add_argument("--as", dest="user"); sp.add_argument("--reason")
    sp.add_argument("--apply", action="store_true", help="record it (human-only)")
    sp.set_defaults(func=cmd_override)

    sp = sub.add_parser("convert"); sp.add_argument("table"); sp.set_defaults(func=cmd_convert)
    sp = sub.add_parser("record-conversion"); sp.add_argument("table")
    sp.set_defaults(func=cmd_record_conversion)

    sp = sub.add_parser("review", help="prepare the reviewer's task"); sp.add_argument("table")
    sp.set_defaults(func=cmd_review)
    sp = sub.add_parser("check-review", help="check review.json is complete (signs nothing off)")
    sp.add_argument("table"); sp.set_defaults(func=cmd_check_review)
    sp = sub.add_parser("record-review"); sp.add_argument("table")
    sp.add_argument("--as", dest="user", required=True); sp.set_defaults(func=cmd_record_review)

    sp = sub.add_parser("validation", help="draft (if missing) and check records/<TABLE>/validation.yaml")
    sp.add_argument("table"); sp.set_defaults(func=cmd_validation)
    sp = sub.add_parser("approve-validation", help="the owner approves the validation file (human-only)")
    sp.add_argument("table"); sp.add_argument("--as", dest="user", required=True)
    sp.add_argument("--reason"); sp.set_defaults(func=cmd_approve_validation)
    sp = sub.add_parser("export", help="export the Teradata table for one run date (credentials from env)")
    sp.add_argument("table"); sp.add_argument("--run-date", required=True); sp.add_argument("--out")
    sp.add_argument("--from-file", help="a CSV baseline instead of Teradata (marked as such everywhere)")
    sp.set_defaults(func=cmd_export)
    sp = sub.add_parser("load-inputs", help="load <SCHEMA.TABLE>.csv files as input tables for mig run")
    sp.add_argument("--from", dest="from_folder", required=True)
    sp.add_argument("--on", choices=["local", "aws"], default="local"); sp.set_defaults(func=cmd_load_inputs)
    sp = sub.add_parser("run", help="run the reviewed jobs of a table for one run date (local or AWS Glue)")
    sp.add_argument("table"); sp.add_argument("--run-date", required=True)
    sp.add_argument("--param", action="append", help="a job parameter, e.g. batch_id=101 (repeatable)")
    sp.add_argument("--on", choices=["local", "aws"], default="local"); sp.set_defaults(func=cmd_run)
    sp = sub.add_parser("reconcile", help="compare the Teradata export with the PySpark output")
    sp.add_argument("table"); sp.add_argument("--run-date", required=True)
    sp.add_argument("--old", help="the export folder (default exports/<TABLE>/<run date>/teradata)")
    sp.add_argument("--new", help="the PySpark output (default runs/shadow/<TABLE>/<run date>, from mig run)")
    sp.add_argument("--format", default="parquet", help="format of the PySpark output")
    sp.set_defaults(func=cmd_reconcile)

    sp = sub.add_parser("status"); sp.add_argument("--wave", type=int); sp.set_defaults(func=cmd_status)
    sp = sub.add_parser("history"); sp.add_argument("table"); sp.set_defaults(func=cmd_history)

    args = p.parse_args(argv)
    args.func(args)
    if args.cmd in ("register", "approve", "reject", "record-conversion", "record-review", "reconcile",
                    "validation", "approve-validation") or \
            (args.cmd == "override" and args.apply):
        _table_blocks(getattr(args, "tables", None) or [args.table])
    # every command that moves a table ends by saying what is now waiting on people
    if args.cmd in ("scan", "register", "record-analysis", "approve", "reject",
                    "record-conversion", "record-review", "reconcile", "approve-validation"):
        _footer()


if __name__ == "__main__":
    main()
