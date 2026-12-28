#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
zip -q -X "$out/NFL-Radio-API.zip" API.md radio-api.mjs play-formatter.mjs play-tracker.mjs api/local.mjs
cp "$out/NFL-Radio-API.zip" .
