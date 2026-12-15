#!/bin/bash

set -e

version=$(yq -e .workspace.package.version Cargo.toml)
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[A-Za-z0-9.-]+)?(\+[A-Za-z0-9.-]+)?$ ]]

tag=$(git tag --list "v$version")
if [ -z "$tag" ]; then
  echo bump=true
elif [ -z "$(git tag --points-at HEAD "$tag")" ]; then
  exit
fi

echo "version=$version"
