#!/usr/bin/env bash
# Release gate. Inside this repository the server builds against ./client
# through a replace directive; anyone depending on the server module gets the
# client version pinned in go.mod instead. This drops the replace and checks
# that the server builds and vets with exactly the pinned version: no build
# error, and Go didn't have to change the pin to make it build.
#
# It modifies go.mod and go.sum in place: run it in a disposable checkout (CI),
# or restore them afterwards (git checkout go.mod go.sum).
set -euo pipefail
cd "$(dirname "$0")/.."

client=github.com/liftbridge-io/liftbridge/client/v3
before=$(go mod edit -json | jq -S '.Require')
go mod edit -dropreplace "$client"
GOFLAGS=-mod=mod go build ./...
GOFLAGS=-mod=mod go vet ./...
after=$(go mod edit -json | jq -S '.Require')
if [ "$before" != "$after" ]; then
  echo "go.mod pins changed when building without the replace:" >&2
  diff <(echo "$before") <(echo "$after") >&2 || true
  echo "Pin $client to the release's client/v3 tag (see RELEASING.md)." >&2
  exit 1
fi
echo "module pins OK"
