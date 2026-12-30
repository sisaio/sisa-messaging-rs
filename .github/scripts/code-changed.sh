#!/usr/bin/env bash
# Prints `true` when a PR or a push to main changes a file that the Rust jobs build, lint, test or
# scan, and `false` when it changes only docs, scripts or other workflows. CI skips its Rust jobs on
# `false`, and CodeQL its Rust scan, on a PR and on a push to main alike.
# Usage: code-changed.sh <base sha> <head sha>
#
# The same file in every sisaio crate repository.
set -euo pipefail

# --no-renames lists a moved file under its old path too, so moving one out of crates/ counts.
files=$(git diff --no-renames --name-only "$1...$2")
printf '%s\n' "$files" >&2

if grep -qE '^(crates|benches|examples|fuzz|\.cargo|\.config)/|^(Cargo\.toml|Cargo\.lock|rust-toolchain\.toml|rustfmt\.toml|clippy\.toml|deny\.toml)$|^\.github/(workflows/(ci|codeql)\.yml|scripts/(code-changed|pr-tested)\.sh)$' <<<"$files"; then
  echo true
else
  echo false
fi
