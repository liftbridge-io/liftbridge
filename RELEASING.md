# Releasing

Releases are built by `.github/workflows/release.yml` from a `release/<version>`
branch (for example `release/26.02.1`) or a manual run with a version.

## The Go client module

The Go client and the generated API code live in `client/`, a separate Go
module (`github.com/liftbridge-io/liftbridge/client/v3`) so that client users
don't depend on the server. The server's `go.mod` points that module at
`./client` with a `replace` directive, so every change to the API, the client
and the server lands in one pull request. Between releases, the version the
server's `go.mod` requires for the client is a placeholder.

Before cutting a release:

1. Tag the client module on the release commit with the next client version:
   `git tag client/v3.X.Y <commit> && git push origin client/v3.X.Y`.
2. Pin the server to it: `go mod edit -require
   github.com/liftbridge-io/liftbridge/client/v3@v3.X.Y`, then `go mod tidy`.
   Keep the `replace`.
3. `./scripts/check-module-pins.sh` (in a scratch checkout, it edits go.mod)
   must pass: the server builds with the pinned client and no replace. The
   release workflow runs it too.

Client versions follow semantic versioning on their own: bump the minor
version when the API gains fields or RPCs, the patch version for fixes. A
breaking change to the client's Go API needs a new major version (`/v4`).
Wire compatibility with older clients is checked by buf (`api/buf.yaml`).

`go install github.com/liftbridge-io/liftbridge@<version>` doesn't work
(Go refuses modules with `replace` directives): install from the release
binaries, the Docker image, or `make install` in a clone.
