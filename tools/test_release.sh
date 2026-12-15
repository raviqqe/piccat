#!/bin/sh

set -e

check=$PWD/tools/check_release.sh
tag=$PWD/tools/tag_release.sh
directory=$(mktemp -d)
trap 'rm -rf "$directory"' EXIT
export HOME="$directory"
export GIT_ALLOW_PROTOCOL=file
cd "$directory"

assert_release() {
  result=$("$check")
  if [ "$result" != "$1" ]; then
    printf 'Expected "%s", got "%s"\n' "$1" "$result" >&2
    exit 1
  fi
}

git init -q
git init -q --bare remote
git remote add origin "$directory/remote"
git config user.name Test
git config user.email test@example.com
git commit -q --allow-empty -m Initial
git tag v1.2.30
git tag -a v1.2.3-rc.1 -m Prerelease

echo '[workspace.package]
version = "1.2.3-rc.1"' >Cargo.toml
assert_release version=1.2.3-rc.1

echo '[workspace.package]
version = "1.2.3"' >Cargo.toml
assert_release 'bump=true
version=1.2.3'

"$tag" v1.2.3
"$tag" v1.2.3
[ "$(git --git-dir=remote tag)" = v1.2.3 ]
assert_release version=1.2.3

git commit -q --allow-empty -m Update
assert_release ''
if "$tag" v1.2.3 2>/dev/null; then
  echo 'Reused a tag on a different commit' >&2
  exit 1
fi

for version in '' 'version = "1.2.*"'; do
  printf '[workspace.package]\n%s\n' "$version" >Cargo.toml
  if "$check" 2>/dev/null; then
    echo "Accepted invalid workspace entry '$version'" >&2
    exit 1
  fi
done
