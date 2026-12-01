#!/usr/bin/env bash
# Release gate. Inside this repository the server builds against ./client
# through a replace directive; anyone depending on the server module gets the
# client version pinned in go.mod instead. This checks that the pin is a
# client/v3 release tag whose client/ tree is the one being released, and that
# the server builds and vets with exactly that version and no replace.
#
# Needs the repository's tags (fetch-depth: 0 in CI). It modifies go.mod and
# go.sum in place: run it in a disposable checkout, or restore them afterwards
# (git checkout go.mod go.sum).
set -euo pipefail
cd "$(dirname "$0")/.."

client=github.com/liftbridge-io/liftbridge/client/v3
fail() {
  echo "$*" >&2
  echo "See RELEASING.md: tag client/v3.X.Y on the release branch, then pin it." >&2
  exit 1
}

ver=$(go mod edit -json | jq -r --arg p "$client" '.Require[] | select(.Path == $p) | .Version')
[[ "$ver" =~ ^v3\.[0-9]+\.[0-9]+$ ]] || fail "$client is pinned to $ver, not a release tag."
git rev-parse -q --verify "refs/tags/client/$ver" >/dev/null || fail "Tag client/$ver doesn't exist."
git diff --quiet "client/$ver" -- client/ ||
  fail "client/ differs from tag client/$ver: the binaries would be built from other client code."

before=$(go mod edit -json | jq -S '.Require')
go mod edit -dropreplace "$client"
GOFLAGS=-mod=mod go build ./... || fail "The server doesn't build with $client $ver."
GOFLAGS=-mod=mod go vet ./... || fail "The server doesn't vet with $client $ver."
after=$(go mod edit -json | jq -S '.Require')
if [ "$before" != "$after" ]; then
  diff <(echo "$before") <(echo "$after") >&2 || true
  fail "go.mod pins changed when building without the replace."
fi
echo "module pins OK ($client $ver)"
