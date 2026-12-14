#!/bin/sh

set -e

script=$PWD/tools/release_build.sh
directory=$(mktemp -d)
trap 'rm -rf "$directory"' EXIT
cd "$directory"

git init --quiet
empty=$(git write-tree)
mkdir -p piccat/src
touch README.md piccat/src/lib.rs
git add .
ordinary=$(git write-tree)
[ "$("$script" "$empty" "$ordinary")" = build=false ]

for file in .cargo/config.toml .github/actions/setup/action.yaml .github/workflows/actions.lock \
  .github/workflows/docker.yaml .github/workflows/release.yaml \
  .dockerignore Dockerfile piccat/Dockerfile piccat-agent/Dockerfile.dockerignore \
  Cargo.toml Cargo.lock piccat-core/Cargo.toml piccat/Cargo.lock piccat/build.rs \
  .config/goreleaser.yml .goreleaser.yaml goreleaser.yaml \
  rust-toolchain rust-toolchain.toml tools/release_build.sh; do
  git read-tree "$ordinary"
  mkdir -p "$(dirname "$file")"
  touch "$file"
  git add "$file"
  changed=$(git write-tree)
  [ "$("$script" "$empty" "$changed")" = build=true ]
  [ "$("$script" "$changed" "$ordinary")" = build=true ]
done

touch goreleaser.yml
git add goreleaser.*
both=$(git write-tree)
git mv goreleaser.yml previous.yml
[ "$("$script" "$both" "$(git write-tree)")" = build=true ]

if "$script" missing "$ordinary" 2>/dev/null; then
  exit 1
fi
