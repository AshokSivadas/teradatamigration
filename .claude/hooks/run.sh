#!/usr/bin/env bash
# Run a hook with the project's virtual environment if there is one (.venv/bin/python),
# otherwise with python3 on the PATH.
dir="${CLAUDE_PROJECT_DIR:-$(pwd)}"
py="$dir/.venv/bin/python"
[[ -x "$py" ]] || py="python3"
exec "$py" "$dir/.claude/hooks/$1"
