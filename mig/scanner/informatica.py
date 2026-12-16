"""Parser for Informatica PowerCenter exports (POWERMART XML).

Returns code objects of three kinds:
  infa_workflow  -> calls sessions
  infa_session   -> calls one mapping; gives the schema of each Teradata target
  infa_mapping   -> reads sources, writes targets; keeps filters, SQL overrides and port expressions
Line numbers are found by searching the text, because the XML parser does not keep them.
"""
from __future__ import annotations

import re
import xml.etree.ElementTree as ET


def is_powercenter(text: str) -> bool:
    return "<POWERMART" in text[:2000]


def _line_range(lines: list[str], tag: str, name: str) -> tuple[int, int]:
    start_pat = re.compile(rf"<{tag}\b[^>]*\bNAME=\"{re.escape(name)}\"")
    for i, ln in enumerate(lines):
        if start_pat.search(ln):
            if ln.rstrip().endswith("/>"):
                return i + 1, i + 1
            for j in range(i, len(lines)):
                if f"</{tag}>" in lines[j]:
                    return i + 1, j + 1
    return 1, len(lines)


def _source_node(src: ET.Element | None, inst_name: str) -> str:
    if src is None:
        return f"external:infa_source:{inst_name.upper()}"
    dbtype = (src.get("DATABASETYPE") or "").lower()
    name, owner = src.get("NAME", inst_name).upper(), (src.get("OWNERNAME") or "").upper()
    if dbtype == "teradata":
        return f"table:{owner}.{name}" if owner else f"table:{name}"
    if dbtype == "flat file":
        return f"external:file:{name}"
    return f"external:{dbtype.replace(' ', '_')}:{owner + '.' if owner else ''}{name}"


def parse_powercenter(text: str, repo: str, path: str) -> list[dict]:
    root = ET.fromstring(re.sub(r"<!DOCTYPE[^>]*>", "", text))
    lines = text.splitlines()
    objects: list[dict] = []
    for folder in root.iter("FOLDER"):
        fname = folder.get("NAME", "")
        sources = {s.get("NAME"): s for s in folder.findall("SOURCE")}
        targets = {t.get("NAME"): t for t in folder.findall("TARGET")}

        # Sessions first: they say which schema each Teradata target table is in.
        target_schema: dict[tuple[str, str], str] = {}
        sessions = []
        for sess in folder.findall("SESSION"):
            mapping = sess.get("MAPPINGNAME")
            for sti in sess.findall("SESSTRANSFORMATIONINST"):
                if sti.get("TRANSFORMATIONTYPE") == "Target Definition":
                    for a in sti.findall("ATTRIBUTE"):
                        if a.get("NAME") == "Table Name Prefix" and a.get("VALUE"):
                            target_schema[(mapping, sti.get("SINSTANCENAME"))] = a.get("VALUE").upper()
            start, end = _line_range(lines, "SESSION", sess.get("NAME"))
            sessions.append({"id": f"infa:{fname}.{sess.get('NAME')}", "kind": "infa_session", "repo": repo,
                             "path": path, "name": sess.get("NAME"), "start": start, "end": end,
                             "calls": [f"infa:{fname}.{mapping}"], "writes": [], "reads": []})

        for m in folder.findall("MAPPING"):
            mname = m.get("NAME")
            reads, writes, logic = set(), set(), []
            inst_table: dict[str, str] = {}
            for inst in m.findall("INSTANCE"):
                itype, tname = inst.get("TYPE"), inst.get("TRANSFORMATION_NAME")
                if itype == "SOURCE":
                    node = _source_node(sources.get(tname), tname)
                    reads.add(node)
                    inst_table[inst.get("NAME")] = node
                elif itype == "TARGET":
                    t = targets.get(tname)
                    schema = target_schema.get((mname, inst.get("NAME")))
                    if not schema and t is not None and "." in (t.get("DESCRIPTION") or ""):
                        schema = t.get("DESCRIPTION").split(".")[0].strip().upper()
                    dbtype = (t.get("DATABASETYPE") if t is not None else "") or ""
                    if dbtype.lower() == "teradata":
                        node = f"table:{schema}.{tname.upper()}" if schema else f"table:{tname.upper()}"
                    else:
                        node = f"external:{dbtype.lower().replace(' ', '_') or 'target'}:{tname.upper()}"
                    writes.add(node)
                    inst_table[inst.get("NAME")] = node
            for tr in m.findall("TRANSFORMATION"):
                attrs = {a.get("NAME"): a.get("VALUE") for a in tr.findall("TABLEATTRIBUTE")}
                item = {"name": tr.get("NAME"), "type": tr.get("TYPE")}
                if attrs.get("Sql Query"):
                    item["sql_override"] = attrs["Sql Query"]
                if attrs.get("Source Filter"):
                    item["source_filter"] = attrs["Source Filter"]
                if attrs.get("Filter Condition"):
                    item["filter"] = attrs["Filter Condition"]
                groups = {g.get("NAME"): g.get("EXPRESSION") for g in tr.findall("GROUP") if g.get("EXPRESSION")}
                if groups:
                    item["router_groups"] = groups
                exprs = {f.get("NAME"): f.get("EXPRESSION") for f in tr.findall("TRANSFORMFIELD")
                         if f.get("EXPRESSION") and f.get("EXPRESSION") != f.get("NAME")}
                if exprs:
                    item["expressions"] = exprs
                item["start"], item["end"] = _line_range(lines, "TRANSFORMATION", tr.get("NAME"))
                logic.append(item)
            params = [v.get("NAME") for v in m.findall("MAPPINGVARIABLE")]
            column_mapping = _column_mapping(m, targets, inst_table, lines)
            start, end = _line_range(lines, "MAPPING", mname)
            objects.append({"id": f"infa:{fname}.{mname}", "kind": "infa_mapping", "repo": repo, "path": path,
                            "name": mname, "folder": fname, "start": start, "end": end,
                            "reads": sorted(reads), "writes": sorted(writes), "calls": [],
                            "transformations": logic, "parameters": params, "column_mapping": column_mapping,
                            "statements": [], "unparsed": 0, "dynamic_sql": False})
        objects.extend(sessions)

        for wf in folder.findall("WORKFLOW"):
            start, end = _line_range(lines, "WORKFLOW", wf.get("NAME"))
            called = [f"infa:{fname}.{ti.get('TASKNAME')}" for ti in wf.findall("TASKINSTANCE")
                      if ti.get("TASKTYPE") == "Session"]
            objects.append({"id": f"infa:{fname}.{wf.get('NAME')}", "kind": "infa_workflow", "repo": repo,
                            "path": path, "name": wf.get("NAME"), "folder": fname, "start": start, "end": end,
                            "calls": called, "writes": [], "reads": []})
    return objects


# --------------------------------------------------------------------------- column mapping
TOKEN = re.compile(r"\$\$\w+|[A-Za-z_][A-Za-z0-9_]*")


def _column_mapping(m: ET.Element, targets: dict, inst_table: dict, lines: list[str]) -> dict[str, dict]:
    """Walk the port connectors back from every target field to source fields.
    Returns {TABLE: {"cols": {COL: row}, "context": [...]}} in the row format of mapping.py."""
    inst_type = {i.get("NAME"): (i.get("TRANSFORMATION_TYPE") or i.get("TYPE"), i.get("TRANSFORMATION_NAME"))
                 for i in m.findall("INSTANCE")}
    trans = {t.get("NAME"): t for t in m.findall("TRANSFORMATION")}
    into = {(c.get("TOINSTANCE"), c.get("TOFIELD")): (c.get("FROMINSTANCE"), c.get("FROMFIELD"))
            for c in m.findall("CONNECTOR")}

    def ports(inst):
        t = trans.get(inst_type.get(inst, (None, inst))[1])
        return {} if t is None else {f.get("NAME"): f for f in t.findall("TRANSFORMFIELD")}

    def attrs(inst):
        t = trans.get(inst_type.get(inst, (None, inst))[1])
        return {} if t is None else {a.get("NAME"): a.get("VALUE") for a in t.findall("TABLEATTRIBUTE")}

    def trace_in(inst, port, depth):
        src = into.get((inst, port))
        return trace_out(*src, depth + 1) if src else ([], [], [], False)

    def trace_out(inst, port, depth):
        """(sources [(node, col)], steps [...], context [...], ok) for an output port."""
        if depth > 50:
            return [], [], [], False
        itype = inst_type.get(inst, ("", ""))[0] or ""
        if itype == "Source Definition":
            return [(inst_table.get(inst, inst), port.upper())], [], [], True
        p = ports(inst).get(port)
        if p is None:
            return [], [], [], False
        a = attrs(inst)
        ctx = []
        if a.get("Sql Query"):
            ctx.append(f"{inst}: SQL override {a['Sql Query']}")
        if a.get("Source Filter"):
            ctx.append(f"{inst}: source filter {a['Source Filter']}")
        if a.get("Filter Condition"):
            ctx.append(f"{inst}: filter {a['Filter Condition']}")
        t = trans.get(inst_type.get(inst, (None, inst))[1])
        group = p.get("GROUP")
        if group and t is not None:
            g = next((g for g in t.findall("GROUP") if g.get("NAME") == group), None)
            if g is not None and g.get("EXPRESSION"):
                ctx.append(f"{inst}: router group {group} = {g.get('EXPRESSION')}")
        expr = p.get("EXPRESSION")
        if expr and expr != port:
            inputs = [n for n in dict.fromkeys(TOKEN.findall(expr))
                      if n in ports(inst) and ports(inst)[n].get("PORTTYPE", "").startswith("INPUT")]
            sources, steps, ok = [], [], True
            for n in inputs:
                s2, st2, cx2, ok2 = trace_in(inst, n, depth)
                sources += [x for x in s2 if x not in sources]
                steps += [x for x in st2 if x not in steps]
                ctx += [x for x in cx2 if x not in ctx]
                ok = ok and ok2
            if expr.strip() not in inputs:          # a bare rename is not a transformation
                steps.append(f"{inst}.{port} = {expr}")
            return sources, steps, ctx, ok
        ref = p.get("REF_FIELD") or port          # router outputs point at their input port
        s2, st2, cx2, ok2 = trace_in(inst, ref, depth)
        return s2, st2, ctx + [x for x in cx2 if x not in ctx], ok2

    out: dict[str, dict] = {}
    for inst, (itype, tname) in inst_type.items():
        if itype != "Target Definition" or inst not in inst_table:
            continue
        table = inst_table[inst].removeprefix("table:")
        tdef = targets.get(tname)
        fields = [f.get("NAME") for f in tdef.findall("TARGETFIELD")] if tdef is not None else []
        start, end = _line_range(lines, "MAPPING", m.get("NAME"))
        entry = out.setdefault(table, {"cols": {}, "context": [], "uses": []})
        for f in fields:
            if (inst, f) not in into:
                continue
            sources, steps, ctx, ok = trace_out(*into[(inst, f)], 0)
            last = steps[-1].split(" = ", 1)[1] if steps else (f"{sources[0][0]}.{sources[0][1]}" if sources else "")
            kind = "unresolved" if not ok else ("system" if not sources else ("derived" if steps else "direct"))
            entry["cols"][f.upper()] = {
                "target_column": f.upper(), "sources": [f"{n.removeprefix('table:')}.{c}" for n, c in sources],
                "rule": last, "kind": kind, "steps": steps[:-1] if steps else [], "context": [],
                "start": start, "end": end, "_src": sources, "_ctx": ctx}
        # context shared by every column is table-level; the rest stays on the column
        cols = list(entry["cols"].values())
        fed = [r for r in cols if r["_src"]] or cols        # columns fed from a source carry the row filters
        shared = [c for c in (fed[0]["_ctx"] if fed else []) if all(c in r["_ctx"] for r in fed)]
        entry["context"] = shared
        for r in cols:
            r["context"] = [c for c in r.pop("_ctx") if c not in shared]
    return out
