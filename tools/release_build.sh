#!/bin/sh

set -e

version() {
  git show "$1:Cargo.toml" | yq -p toml -e '.workspace.package.version | select(tag == "!!str" and test("[^[:space:]]"))'
}

before=$(version "$1")
after=$(version "$2")

if [ "$before" = "$after" ]; then
  echo build=false
else
  echo build=true
fi
