#!/usr/bin/env bash
set -euo pipefail

project_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)
fetch_snapshot=0
if [[ ${1:-} == --fetch-snapshot ]]; then
    fetch_snapshot=1
    shift
fi
if [[ $# -ne 0 ]]; then
    printf 'usage: %s [--fetch-snapshot]\n' "$0" >&2
    exit 2
fi
python_bin=$(command -v python3)
package_list=$(mktemp "${TMPDIR:-/tmp}/rs-event-bus-package-list.XXXXXX")
venv_root=
cleanup() {
    if [[ -n "$venv_root" ]]; then
        rm -rf "$venv_root"
    fi
    rm -f "$package_list"
}
trap cleanup EXIT

if ! "$python_bin" -c 'import importlib.metadata as m; assert m.version("markdown-it-py") == "3.0.0" and m.version("mdurl") == "0.1.2"' 2>/dev/null; then
    venv_root=$(mktemp -d "${TMPDIR:-/tmp}/rs-event-bus-doc-check.XXXXXX")
    "$python_bin" -m venv "$venv_root/venv"
    python_bin="$venv_root/venv/bin/python"
    "$python_bin" -m pip install --disable-pip-version-check -r "$project_root/scripts/requirements-doc-check.txt"
    export PATH="$venv_root/venv/bin:$PATH"
fi

cd "$project_root"
cargo package --list --locked --allow-dirty > "$package_list"
"$project_root/scripts/run-documentation-checks.sh" contract "$package_list"
if [[ $fetch_snapshot -eq 1 ]]; then
    "$project_root/scripts/run-documentation-checks.sh" examples --fetch-snapshot
else
    "$project_root/scripts/run-documentation-checks.sh" examples
fi
