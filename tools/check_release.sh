#!/bin/sh

set -e

version() (
  git show $1:Cargo.toml | yq -p toml -e .workspace.package.version
)

version=$(version HEAD)

echo version=$version

if [ $version != $(version HEAD^) ]; then
  echo bump=true
fi
