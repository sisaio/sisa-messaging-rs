#!/usr/bin/env bash
# Prints the crates this repository publishes, each after the ones it depends on, the order
# crates.io accepts them in. A dev-dependency by path alone has no version, isn't part of the
# published crate, and doesn't count. release.yml runs it.
#
# The same file in every sisaio crate repository.
set -euo pipefail

cargo metadata --no-deps --format-version 1 | python3 -c '
import graphlib, json, sys

packages = {package["name"]: package for package in json.load(sys.stdin)["packages"] if package["publish"] != []}
needs = {
    name: sorted({needed["name"] for needed in package["dependencies"] if needed["name"] in packages and needed["req"] != "*"})
    for name, package in packages.items()
}
print(*graphlib.TopologicalSorter(needs).static_order(), sep="\n")
'
