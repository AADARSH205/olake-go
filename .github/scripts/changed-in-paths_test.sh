#!/usr/bin/env bash
set -euo pipefail

# Stub gh so this runs offline and never needs a GitHub token.
bin=$(mktemp -d)
trap 'rm -rf "$bin"' EXIT
printf '%s\n' '#!/bin/bash' 'printf "%s\n" "$FILES"' > "$bin/gh"
chmod +x "$bin/gh"
export PATH="$bin:$PATH" GITHUB_REPOSITORY=example/repo PR_NUMBER=1
export GITHUB_EVENT_NAME=pull_request

check() {
  local actual
  actual=$(FILES="$1" bash "$(dirname "$0")/changed-in-paths.sh" <<< "$2")
  if [[ "$actual" != "$3" ]]; then
    printf 'Expected %s for %q, got %s\n' "$3" "$1" "$actual" >&2
    exit 1
  fi
}

check $'README.md\ntests/my suite/sample.go' 'tests/**/*.go' true
check 'docs/about Makefile' 'Makefile' false
check 'tests/suite/file.go' $'Makefile\ntests/**/*.go' true
check '' '*' false
GITHUB_EVENT_NAME=push check 'Makefile' 'Makefile' false
