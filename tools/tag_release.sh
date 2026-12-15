#!/bin/sh

set -e

tag=${1:?}
if [ -z "$(git tag --points-at HEAD "$tag")" ]; then
  git tag "$tag"
fi

git push origin "refs/tags/$tag"
