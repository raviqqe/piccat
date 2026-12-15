#!/bin/sh

set -e

version=$(yq -e '.workspace.package.version | select(test("^[0-9]+[.][0-9]+[.][0-9]+(-[A-Za-z0-9.-]+)?([+][A-Za-z0-9.-]+)?$"))' Cargo.toml)
tag=v$version

echo "tag=$tag"

if ! git tag --list | grep -q "$tag" || [ -n "$(git tag --points-at HEAD "$tag")" ]; then
  echo "version=$version"
fi
