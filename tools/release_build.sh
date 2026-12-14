#!/bin/sh

set -e

changes=$(git --glob-pathspecs diff --name-only --no-renames "$1" "$2" -- \
  .cargo .github/actions/setup .github/workflows/actions.lock \
  .github/workflows/docker.yaml .github/workflows/release.yaml \
  .dockerignore '**/Dockerfile' '**/Dockerfile.dockerignore' \
  '**/Cargo.toml' '**/Cargo.lock' '**/build.rs' \
  '.config/goreleaser.y*ml' '.goreleaser.y*ml' 'goreleaser.y*ml' \
  rust-toolchain rust-toolchain.toml tools/release_build.sh)

if [ -n "$changes" ]; then
  echo build=true
else
  echo build=false
fi
