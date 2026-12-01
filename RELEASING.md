# Releasing

Releases are built by `.github/workflows/release.yml` from a `release/<version>`
branch (for example `release/26.02.1`): pushing the branch runs it, or run it
manually (`workflow_dispatch`) on that branch. The draft GitHub release tags
the commit that was built.

## The Go client module

The Go client and the generated API code live in `client/`, a separate Go
module (`github.com/liftbridge-io/liftbridge/client/v3`) so that client users
don't depend on the server. The server's `go.mod` points that module at
`./client` with a `replace` directive, so every change to the API, the client
and the server lands in one pull request. On master, the client version the
server's `go.mod` requires is a placeholder; only release branches pin it.

## Steps

1. Create the release branch from master: `git switch -c release/26.02.1 master`.
2. Tag the client module on that commit, with the next client version, and
   push the tag:
   `git tag client/v3.X.Y && git push origin client/v3.X.Y`.
   Never move or delete a pushed `client/v3.*` tag: the Go checksum database
   records its contents, and a changed tag breaks every user's build.
3. Pin the server to it, keeping the `replace`, and commit on the release
   branch:
   `go mod edit -require github.com/liftbridge-io/liftbridge/client/v3@v3.X.Y && go mod tidy`.
   Don't change anything under `client/` after the tag.
4. Check it (in a scratch checkout: the script edits go.mod):
   `./scripts/check-module-pins.sh`. It verifies that the pin is a release
   tag, that `client/` matches the tag, and that the server builds with the
   pinned client and no `replace`. The release workflow runs it too.
5. Push the branch. Release branches aren't merged back: master keeps the
   placeholder.

Client versions follow semantic versioning on their own: bump the minor
version when the API gains fields or RPCs, the patch version for fixes, and
skip the tag when `client/` hasn't changed since the last one (pin that one
again). A breaking change to the client's Go API needs a new major version
(`/v4`). Wire compatibility with older clients is checked by buf
(`api/buf.yaml`, WIRE rules).

`go install github.com/liftbridge-io/liftbridge@<version>` doesn't work
(Go refuses modules with `replace` directives): install from the release
binaries, the Docker image, or `go install .` in a clone.

## Regenerating the API code

After editing `api/api.proto`, run `make api` and commit the generated code
(`client/api`, `api/py`) in the same pull request. CI regenerates it and fails
if the committed code differs. The generator versions are pinned in
`api/Makefile`.
