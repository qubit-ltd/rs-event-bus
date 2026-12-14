#!/usr/bin/env bash
set -euo pipefail

project_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)
if [[ $# -eq 0 ]]; then
    "$project_root/.infra/bin/prepare-pinned-rs-atomic.sh"
fi
exec "$project_root/.infra/bootstrap.sh" .infra/bin/prepare-local-path-dependencies.sh "$@"
