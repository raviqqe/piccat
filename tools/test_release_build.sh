#!/bin/sh

set -e

script=$PWD/tools/release_build.sh
directory=$(mktemp -d)
trap 'rm -rf "$directory"' EXIT
cd "$directory"

manifest() {
  printf '%s\n' "$@" >Cargo.toml
  git add Cargo.toml
  git write-tree
}

git init --quiet
empty=$(git write-tree)
base=$(manifest '[workspace.package]' 'version = "0.1.0"')
release=$(manifest '[workspace.package]' 'version = "0.2.0"')
[ "$("$script" "$base" "$release")" = build=true ]

touch Cargo.lock
git add Cargo.lock
dependencies=$(manifest '[workspace.package]' 'version="0.1.0" # unchanged' '[workspace.dependencies]' 'serde = { version = "1.0.0" }')
[ "$("$script" "$base" "$dependencies")" = build=false ]

for invalid in missing "$empty" \
  "$(manifest 'bad toml')" \
  "$(manifest '[workspace.package]')" \
  "$(manifest 'workspace.package.version = 1')" \
  "$(manifest 'workspace.package.version = ""')"; do
  if "$script" "$base" "$invalid" 2>/dev/null || "$script" "$invalid" "$base" 2>/dev/null; then
    exit 1
  fi
done
