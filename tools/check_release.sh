#!/bin/sh

set -e

version() (
  yq -p toml -e .workspace.package.version
)

version=$(cat Cargo.toml | version)

echo version=$version

if [ $version != $(git show HEAD^:Cargo.toml | version) ]; then
  echo bump=true
fi
