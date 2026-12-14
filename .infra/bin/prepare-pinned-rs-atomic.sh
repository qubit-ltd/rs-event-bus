#!/usr/bin/env bash
set -euo pipefail

project_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)
dependency_path="$project_root/../rs-atomic"
dependency_revision=b67c6dbff44b871063cfb9d439cabca1093d3bd0
dependency_repository=${RS_ATOMIC_REPOSITORY:-https://github.com/qubit-ltd/rs-atomic.git}

verify_checkout() {
    local actual_revision actual_status
    actual_revision=$(git -C "$dependency_path" rev-parse HEAD) || {
        echo "error: rs-atomic sibling is not a Git checkout: $dependency_path" >&2
        return 1
    }
    [[ "$actual_revision" == "$dependency_revision" ]] || {
        echo "error: rs-atomic sibling revision mismatch: expected $dependency_revision, got $actual_revision" >&2
        return 1
    }
    actual_status=$(git -C "$dependency_path" status --porcelain --untracked-files=all) || {
        echo "error: cannot inspect rs-atomic sibling: $dependency_path" >&2
        return 1
    }
    [[ -z "$actual_status" ]] || {
        echo "error: rs-atomic sibling checkout is dirty: $dependency_path" >&2
        printf '%s\n' "$actual_status" >&2
        return 1
    }
}

if [[ -e "$dependency_path" || -L "$dependency_path" ]]; then
    verify_checkout
    exit
fi

staging_root=$(mktemp -d "$(dirname "$dependency_path")/.rs-atomic.prepare.XXXXXX")
cleanup() {
    rm -rf -- "$staging_root"
}
trap cleanup EXIT

staged_checkout="$staging_root/checkout"
git init --quiet "$staged_checkout"
git -C "$staged_checkout" remote add origin "$dependency_repository"
git -C "$staged_checkout" fetch --quiet --depth 1 origin "$dependency_revision"
git -C "$staged_checkout" checkout --quiet --detach FETCH_HEAD

actual_revision=$(git -C "$staged_checkout" rev-parse HEAD)
[[ "$actual_revision" == "$dependency_revision" ]] || {
    echo "error: fetched rs-atomic revision mismatch: expected $dependency_revision, got $actual_revision" >&2
    exit 1
}
actual_status=$(git -C "$staged_checkout" status --porcelain --untracked-files=all)
[[ -z "$actual_status" ]] || {
    echo "error: fetched rs-atomic checkout is dirty: $staged_checkout" >&2
    printf '%s\n' "$actual_status" >&2
    exit 1
}

if [[ -e "$dependency_path" || -L "$dependency_path" ]]; then
    echo "error: refusing to replace existing rs-atomic sibling: $dependency_path" >&2
    exit 1
fi
mv -- "$staged_checkout" "$dependency_path"
verify_checkout
echo "prepared rs-atomic sibling at $dependency_revision: $dependency_path"
