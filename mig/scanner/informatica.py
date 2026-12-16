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
            for inst in m.findall("INSTANCE"):
                itype, tname = inst.get("TYPE"), inst.get("TRANSFORMATION_NAME")
                if itype == "SOURCE":
                    reads.add(_source_node(sources.get(tname), tname))
                elif itype == "TARGET":
                    t = targets.get(tname)
                    schema = target_schema.get((mname, inst.get("NAME")))
                    if not schema and t is not None and "." in (t.get("DESCRIPTION") or ""):
                        schema = t.get("DESCRIPTION").split(".")[0].strip().upper()
                    dbtype = (t.get("DATABASETYPE") if t is not None else "") or ""
                    if dbtype.lower() == "teradata":
                        writes.add(f"table:{schema}.{tname.upper()}" if schema else f"table:{tname.upper()}")
                    else:
                        writes.add(f"external:{dbtype.lower().replace(' ', '_') or 'target'}:{tname.upper()}")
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
            start, end = _line_range(lines, "MAPPING", mname)
            objects.append({"id": f"infa:{fname}.{mname}", "kind": "infa_mapping", "repo": repo, "path": path,
                            "name": mname, "folder": fname, "start": start, "end": end,
                            "reads": sorted(reads), "writes": sorted(writes), "calls": [],
                            "transformations": logic, "parameters": params,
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
