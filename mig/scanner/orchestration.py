"""Parsers for orchestration: Azkaban .job files and the shell scripts they run.

A job runs a command, usually `sh <script> <args>`. A script can run BTEQ files
(`bteq < x.bteq`, `envsubst < x.bteq | bteq`), start Informatica workflows (`pmcmd startworkflow`),
run other scripts, and trigger downstream DAGs (`trigger_dag.sh <dag>`).
"""
from __future__ import annotations

import re
import shlex

BTEQ_FILE = re.compile(r"([\w./${}-]+\.bteq)\b")
SCRIPT_CALL = re.compile(r"\b(?:sh|bash|\.)\s+([\w./${}-]+\.sh)\b")
DAG = re.compile(r"trigger_dag\.sh\s+([\w.-]+)")
PMCMD = re.compile(r"\bpmcmd\s+startworkflow\b(.*)", re.I)


def parse_job(text: str, repo: str, path: str) -> dict:
    props = {}
    for line in text.splitlines():
        if "=" in line and not line.strip().startswith("#"):
            k, v = line.split("=", 1)
            props[k.strip()] = v.strip()
    name = path.rsplit("/", 1)[-1].removesuffix(".job")
    command = props.get("command", "")
    try:
        tokens = shlex.split(command)
    except ValueError:
        tokens = command.split()
    script, args = None, []
    for i, t in enumerate(tokens):
        if t.endswith(".sh"):
            script, args = t, tokens[i + 1:]
            break
    return {"id": f"job:{repo}:{name}", "kind": "azkaban_job", "repo": repo, "path": path, "name": name,
            "type": props.get("type"), "command": command, "script": script, "args": args,
            "dependencies": [d.strip() for d in props.get("dependencies", "").split(",") if d.strip()],
            "inline": {"bteq": BTEQ_FILE.findall(command), "pmcmd": bool(PMCMD.search(command)),
                       "dags": DAG.findall(command)}}


def parse_shell(text: str, repo: str, path: str) -> dict:
    code = "\n".join(ln for ln in text.splitlines() if not ln.lstrip().startswith("#"))
    pm = PMCMD.findall(code)
    literal_wf = []
    for rest in pm:
        toks = rest.replace("\\\n", " ").split()
        if toks and not toks[-1].startswith("$"):
            literal_wf.append(toks[-1].strip('"'))
    return {"id": f"shell:{repo}:{path}", "kind": "shell", "repo": repo, "path": path,
            "name": path.rsplit("/", 1)[-1], "lines": len(text.splitlines()),
            "bteq": BTEQ_FILE.findall(code), "scripts": SCRIPT_CALL.findall(code),
            "pmcmd": bool(pm), "workflows": literal_wf, "dags": DAG.findall(code),
            "uses_args": bool(re.search(r"\$[1-9@*]", code)),
            "runs_bteq_inline": bool(re.search(r"\bbteq\s*<<", code))}
