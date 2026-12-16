"""Column mapping (source-to-target): for every target column, its source columns, the rule that
computes it, the steps in between (volatile tables, subqueries) and the joins and filters that apply.

Works on the SQL of BTEQ scripts and stored procedures with sqlglot. Informatica column mapping is built
in informatica.py from the port connectors and returned in the same row format.

Row format (one per target column):
  {target_column, sources: ["TABLE.COL", ...], rule, kind, steps: [...], context: [...], start, end}
  kind: direct (copied), derived (computed), system (no source column: CURRENT_DATE, literal, parameter),
        unresolved (SELECT *, a column that cannot be placed), not_loaded (in the DDL, never written),
        unmapped (no code to map: a view or a producer named in overrides/overrides.yaml)
"""
from __future__ import annotations

import re

import sqlglot
from sqlglot import exp

from .sql import table_name

MAP_TYPES = {"INSERT", "MERGE", "UPDATE", "CREATE_TABLE"}


# --------------------------------------------------------------------------- scopes
def _from_items(sel: exp.Select) -> list:
    items = []
    frm = sel.args.get("from") or sel.args.get("from_")
    if frm is not None:
        items.append(frm.this)
    for j in sel.args.get("joins") or []:
        items.append(j.this)
    return items


def _scope(sel: exp.Expression, ctes: dict) -> dict:
    """alias -> ("table", NAME) or ("query", Select)."""
    out = {}
    if not isinstance(sel, exp.Select):
        return out
    for item in _from_items(sel):
        if isinstance(item, exp.Table):
            name = table_name(item)
            alias = (item.alias or item.name).upper()
            if name in ctes:
                out[alias] = ("query", ctes[name])
            else:
                out[alias] = ("table", name)
        elif isinstance(item, exp.Subquery):
            out[(item.alias or "").upper()] = ("query", item.this)
    return out


def _context(sel: exp.Expression, label: str = "") -> list[str]:
    """Joins, WHERE, QUALIFY and GROUP BY of a SELECT, as readable text."""
    if not isinstance(sel, exp.Select):
        return []
    pre = f"{label}: " if label else ""
    out = []
    for j in sel.args.get("joins") or []:
        side = (j.args.get("side") or "").upper()
        kind = (j.args.get("kind") or "").upper()
        tgt = j.this
        name = table_name(tgt) if isinstance(tgt, exp.Table) else f"({tgt.alias or 'subquery'})"
        on = j.args.get("on")
        out.append(f"{pre}{' '.join(x for x in (side, kind) if x)} JOIN {name}".replace("  ", " ").strip()
                   + (f" ON {on.sql('teradata')}" if on is not None else ""))
    for key, word in (("where", "WHERE"), ("qualify", "QUALIFY"), ("group", "GROUP BY"), ("having", "HAVING")):
        node = sel.args.get(key)
        if node is not None:
            body = node.this if key in ("where", "qualify", "having") else node
            text = body.sql("teradata") if key != "group" else ", ".join(e.sql("teradata") for e in node.expressions)
            out.append(f"{pre}{word} {text}")
    return out


def _projection(sel: exp.Expression, name: str):
    if not isinstance(sel, exp.Select):
        return None
    for e in sel.expressions:
        if e.alias_or_name.upper() == name:
            return e
    return None


# --------------------------------------------------------------------------- resolution
def _resolve(col: exp.Column, sel, ctes, ddl, known_cols, depth=0):
    """Return (sources [(TABLE, COL)], steps, context, ok)."""
    if depth > 20:
        return [], [], [], False
    scope = _scope(sel, ctes)
    q, name = (col.table or "").upper(), col.name.upper()
    src = scope.get(q) if q else None
    if not q:
        if len(scope) == 1:
            src = next(iter(scope.values()))
        else:
            cands = []
            for alias, s in scope.items():
                if s[0] == "table" and name in (ddl.get(s[1]) or known_cols.get(s[1]) or {}):
                    cands.append(s)
                elif s[0] == "query" and _projection(s[1], name) is not None:
                    cands.append(s)
            src = cands[0] if len(cands) == 1 else None
    if src is None:
        return [], [], [], False
    if src[0] == "table":
        return [(src[1], name)], [], [], True
    inner = src[1]
    proj = _projection(inner, name)
    if proj is None:
        return [], [], [], False
    sources, steps, ctx, ok = _resolve_expr(proj.unalias() if isinstance(proj, exp.Alias) else proj,
                                            inner, ctes, ddl, known_cols, depth + 1)
    label = q or "subquery"
    body = (proj.unalias() if isinstance(proj, exp.Alias) else proj)
    if not isinstance(body, exp.Column):
        steps = steps + [f"{label}.{name} = {body.sql('teradata')}"]
    return sources, steps, ctx + _context(inner, label), ok


VARIABLES: set = set()     # set per code object by map_code


def _resolve_expr(e: exp.Expression, sel, ctes, ddl, known_cols, depth=0):
    sources, steps, ctx, ok = [], [], [], True
    cols = [e] if isinstance(e, exp.Column) else list(e.find_all(exp.Column))
    for c in cols:
        if isinstance(c.this, exp.Star):
            return [], [], [], False
        if not c.table and c.name.upper() in VARIABLES:
            continue
        s, st, cx, good = _resolve(c, sel, ctes, ddl, known_cols, depth)
        ok = ok and good
        sources += [x for x in s if x not in sources]
        steps += [x for x in st if x not in steps]
        ctx += [x for x in cx if x not in ctx]
    return sources, steps, ctx, ok


def _kind(expr: exp.Expression, sources, ok) -> str:
    if not ok:
        return "unresolved"
    if not sources:
        return "system"
    if isinstance(expr, exp.Column) and not (not expr.table and expr.name.upper() in VARIABLES):
        return "direct"
    return "derived"


def _row_tables(sel, ctes) -> list[tuple[str, str]]:
    out = []
    for alias, s in _scope(sel, ctes).items():
        if s[0] == "table":
            out.append((s[1], "*"))
    return out


def _row(target_col, expr, sel, ctes, ddl, known_cols, st):
    body = expr.unalias() if isinstance(expr, exp.Alias) else expr
    sources, steps, ctx, ok = _resolve_expr(body, sel, ctes, ddl, known_cols)
    kind = _kind(body, sources, ok)
    if kind == "direct" and steps:
        kind = "derived"
    if kind == "system" and body.find(exp.AggFunc) is not None:     # COUNT(*): counts source rows
        sources, kind = _row_tables(sel, ctes), "derived"
    return {"target_column": target_col, "sources": [f"{t}.{c}" for t, c in sources],
            "rule": body.sql("teradata"), "kind": kind, "steps": steps, "context": ctx,
            "start": st["start"], "end": st["end"], "_src": sources,
            "_bare": isinstance(body, exp.Column), "_stmt": st.get("type")}


# --------------------------------------------------------------------------- statements
def map_statement(st: dict, ddl: dict, known_cols: dict) -> tuple[str | None, list[dict], list[str]]:
    """Return (target, rows, table_context) for one INSERT / MERGE / UPDATE / CREATE ... AS statement."""
    if st.get("type") not in MAP_TYPES or not st.get("_sql"):
        return None, [], []
    try:
        tree = sqlglot.parse_one(st["_sql"], read="teradata")
    except Exception:
        return st.get("target"), [], []
    target = st.get("target")
    ctes = {}
    for cte in tree.find_all(exp.CTE):
        ctes[cte.alias_or_name.upper()] = cte.this
    rows, tctx = [], []

    if isinstance(tree, (exp.Insert, exp.Create)):
        sel = tree.expression
        while isinstance(sel, exp.Subquery):
            sel = sel.this
        if not isinstance(sel, exp.Select):
            return target, [], []
        if isinstance(tree, exp.Insert) and isinstance(tree.this, exp.Schema):
            tcols = [c.name.upper() for c in tree.this.expressions]
        elif isinstance(tree, exp.Insert):
            tcols = list((ddl.get(target) or {}).keys())
        else:
            tcols = [e.alias_or_name.upper() for e in sel.expressions]
        if any(isinstance(e, exp.Star) or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star))
               for e in sel.expressions):
            return target, [{"target_column": "*", "sources": [], "rule": "SELECT *", "kind": "unresolved",
                             "steps": [], "context": [], "start": st["start"], "end": st["end"], "_src": []}], []
        for tc, e in zip(tcols, sel.expressions):
            rows.append(_row(tc, e, sel, ctes, ddl, known_cols, st))
        tctx = _context(sel)

    elif isinstance(tree, exp.Merge):
        using = tree.args.get("using")
        alias = (using.alias or (using.name if isinstance(using, exp.Table) else "")).upper()
        src = table_name(using) if isinstance(using, exp.Table) else None
        tgt_alias = (tree.this.alias or tree.this.name).upper()
        # a stand-in SELECT so columns resolve against the USING source and the target itself
        fake = exp.select("*").from_(exp.to_table(src).as_(alias) if src else using)
        fake = fake.join(exp.to_table(target).as_(tgt_alias))
        on = tree.args.get("on")
        tctx = [f"MERGE ON {on.sql('teradata')}"] if on is not None else []
        by_col: dict[str, dict] = {}
        applies: dict[str, list] = {}
        for w in tree.args["whens"].expressions:
            then = w.args.get("then")
            matched = "WHEN MATCHED" if w.args.get("matched") else "WHEN NOT MATCHED"
            if isinstance(then, exp.Insert) and isinstance(then.this, exp.Tuple):
                for c, v in zip(then.this.expressions, then.expression.expressions):
                    r = _row(c.name.upper(), v, fake, ctes, ddl, known_cols, st)
                    by_col.setdefault(r["target_column"], r)
                    applies.setdefault(r["target_column"], []).append("insert")
            elif isinstance(then, exp.Update):
                for eq in then.expressions:
                    c = eq.this.name.upper()
                    r = _row(c, eq.expression, fake, ctes, ddl, known_cols, st)
                    if c in by_col and by_col[c]["rule"] != r["rule"]:
                        by_col[c]["steps"].append(f"on update: {r['rule']}")
                    by_col.setdefault(c, r)
                    applies.setdefault(c, []).append("update")
        for c, r in by_col.items():
            r["context"].insert(0, "MERGE " + " and ".join(applies[c]))
        rows = list(by_col.values())

    elif isinstance(tree, exp.Update):
        frm = tree.args.get("from") or tree.args.get("from_")
        froms = []
        if frm is not None:
            froms = [frm.this] + [j.this for j in (tree.args.get("joins") or [])]
            froms += [x for x in frm.find_all(exp.Table) if x not in froms]
        sel = exp.select("*").from_(froms[0] if froms else tree.this)
        for j in froms[1:]:
            sel = sel.join(j)
        for eq in tree.expressions:
            rows.append(_row(eq.this.name.upper(), eq.expression, sel, ctes, ddl, known_cols, st))
        if tree.args.get("where") is not None:
            tctx = [f"WHERE {tree.args['where'].this.sql('teradata')}"]
    return target, rows, tctx


# --------------------------------------------------------------------------- code objects
def map_code(obj: dict, ddl: dict) -> dict[str, dict]:
    """Column mapping for every real table a BTEQ script or procedure writes.
    Volatile tables are replaced by what they were built from, with the step recorded."""
    global VARIABLES
    VARIABLES = set(obj.get("variables", []))
    internal = set(obj.get("internal", []))
    vt: dict[str, dict] = {}            # VT -> {"cols": {COL: row}, "context": [...], "uses": [...]}
    out: dict[str, dict] = {}           # TABLE -> {"rows": {COL: row}, "context": [...]}
    loop_ctx = None
    for st in obj.get("statements", []):
        if st.get("role") == "cursor":
            loop_ctx = f"row by row over cursor ({', '.join(st.get('sources', []))})"
        if st.get("type") == "DELETE" and st.get("target") and st["target"] not in internal:
            note = f"DELETE at lines {st['start']}-{st['end']}" + (
                f", {loop_ctx}" if st.get("loop_sources") and loop_ctx else "")
            e = out.setdefault(st["target"], {"cols": {}, "context": [], "uses": []})
            e["context"].append(note)
            continue
        target, rows, tctx = map_statement(st, ddl, {k: v["cols"] for k, v in vt.items()})
        if not target or not rows:
            continue
        for r in rows:
            _expand_vt(r, vt, internal)
        if st.get("loop_sources") and loop_ctx:
            tctx = tctx + [loop_ctx]
        used = [x for x in st.get("sources", []) if x in internal]
        if target not in internal:
            # row filters of the volatile tables this statement reads apply to the whole target
            stack, seen = list(used), set()
            while stack:
                v = stack.pop(0)
                if v in seen or v not in vt:
                    continue
                seen.add(v)
                tctx = tctx + [f"{v}: {c}" for c in vt[v]["context"]]
                stack += vt[v]["uses"]
        bucket = vt if target in internal else out
        entry = bucket.setdefault(target, {"cols": {}, "context": [], "uses": []})
        entry["uses"] += [u for u in used if u not in entry["uses"]]
        for r in rows:
            prev = entry["cols"].get(r["target_column"])
            if prev is None:
                entry["cols"][r["target_column"]] = r
            elif prev.get("_stmt") == "UPDATE" and r.get("_stmt") != "UPDATE":
                r["steps"].append(f"also set by UPDATE at lines {prev['start']}-{prev['end']}: {prev['rule']}")
                entry["cols"][r["target_column"]] = r
            elif prev["rule"] != r["rule"]:
                verb = "UPDATE" if r.get("_stmt") == "UPDATE" else "also set"
                prev["steps"].append(f"{verb} at lines {r['start']}-{r['end']}: {r['rule']}")
        entry["context"] += [c for c in tctx if c not in entry["context"]]
    return out


def _expand_vt(row: dict, vt: dict, internal: set, depth: int = 0) -> None:
    if depth > 20:
        return
    new_src, changed = [], False
    for t, c in row["_src"]:
        if t in internal and t in vt and c in vt[t]["cols"]:
            inner = vt[t]["cols"][c]
            changed = True
            if row.get("_bare") and len(row["_src"]) == 1 and inner["kind"] not in ("direct", "system"):
                row["steps"].append(f"via {t}.{c}")       # the target takes the volatile column as is:
                row["rule"] = inner["rule"]               # show the rule that really computes it
            elif inner["kind"] not in ("direct",):
                row["steps"].append(f"{t}.{c} = {inner['rule']}")
            row["steps"] += [s for s in inner["steps"] if s not in row["steps"]]
            row["context"] += [x for x in inner["context"] if x not in row["context"]]
            if inner["kind"] in ("derived", "unresolved"):
                row["kind"] = inner["kind"] if row["kind"] != "unresolved" else row["kind"]
            for s in inner["_src"]:
                if s not in new_src:
                    new_src.append(s)
        elif t in internal:
            row["kind"] = "unresolved"
        else:
            if (t, c) not in new_src:
                new_src.append((t, c))
    if changed:
        if row["kind"] == "direct" and any(not x.startswith(("also set", "UPDATE at")) for x in row["steps"]):
            row["kind"] = "derived"
        row["_src"] = new_src
        row["sources"] = [f"{t}.{c}" for t, c in new_src]
        if row["kind"] == "system" and new_src:
            row["kind"] = "direct"
        _expand_vt(row, vt, internal, depth + 1)


def clean_row(r: dict, table: str, producer: dict) -> dict:
    out = {k: v for k, v in r.items() if not k.startswith("_")}
    out.update({"target_table": table, "producer": producer.get("id"), "repo": producer.get("repo"),
                "path": producer.get("path")})
    return out


def combine(table: str, per_producer: list[tuple[dict, dict | None]], ddl_cols: dict) -> dict:
    """Merge the mappings of every producer of one table.
    per_producer: [(producer object, mapped or None)], main producer first.
    Columns no producer writes are not_loaded; with no mappable producer at all they are unmapped."""
    rows, context, covered = [], [], set()
    many = len(per_producer) > 1
    for obj, mapped in per_producer:
        if mapped is None:
            continue
        tag = f"[{obj['name']}] " if many else ""
        context += [tag + c for c in mapped.get("context", [])]
        cols = mapped["cols"]
        order = [c for c in ddl_cols if c in cols] + [c for c in cols if c not in ddl_cols]
        for c in order:
            rows.append(clean_row(cols[c], table, obj))
            covered.add(c)
    mappable = any(m is not None for _, m in per_producer)
    main = per_producer[0][0]
    for c in ddl_cols:
        if c not in covered:
            rows.append(clean_row({"target_column": c, "sources": [], "rule": "",
                                   "kind": "not_loaded" if mappable else "unmapped",
                                   "steps": [], "context": [], "start": None, "end": None}, table, main))
    pos = {c: i for i, c in enumerate(list(ddl_cols))}
    rows.sort(key=lambda r: (pos.get(r["target_column"], len(pos)), r["producer"] != main["id"]))
    return {"table_context": context, "columns": rows}


def table_context(mapped: dict | None) -> list[str]:
    return list((mapped or {}).get("context", []))


TOKEN = re.compile(r"[A-Za-z_][A-Za-z0-9_$#]*")
