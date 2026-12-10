#!/usr/bin/env bash
# First-time install. Existing checkouts are not overwritten.
set -euo pipefail

repo=https://github.com/CurioForges/RunnerMeld.git
dest=${RUNNERMELD_INSTALL_DIR:-"$HOME/RunnerMeld"}
ref=${RUNNERMELD_INSTALL_REF:-master}
if [[ -e "$dest" || -L "$dest" ]]; then
    printf 'Install directory already exists: %s\nChoose another with RUNNERMELD_INSTALL_DIR.\n' "$dest" >&2
    exit 1
fi
for cmd in git python3 node cargo npm; do
    command -v "$cmd" >/dev/null || { printf 'Install %s first.\n' "$cmd" >&2; exit 1; }
done
python3 -c 'import sys; sys.exit(0 if sys.version_info >= (3,11,4) else "Python 3.11.4 or newer is required")'
git clone --depth 1 "--branch=$ref" -- "$repo" "$dest"
venv="$dest/.runtime/cli"
python3 -m venv "$venv"
"$venv/bin/python" -m pip install --disable-pip-version-check --no-deps "$dest"
exec "$venv/bin/runnermeld" deploy --project-dir "$dest" "$@"
