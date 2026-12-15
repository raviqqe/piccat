#!/bin/sh

set -e

version() (
  yq -p toml -e .workspace.package.version
)

echo version=$version

if [ $version != $(git show HEAD^:Cargo.toml | get_version) ]; then
  echo bump=true
fi
