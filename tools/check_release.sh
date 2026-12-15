#!/bin/sh

set -e

version() (
  git show $1:Cargo.toml | yq -p toml -e .workspace.package.version
)

version=$(version HEAD)

if [ $version != $(version HEAD^) ]; then
  echo version=$version
fi
