# AGENTS.md

Guidance for AI coding agents (and humans) working in this repository.

## What this is

setddblock is a [setlock](https://cr.yp.to/daemontools/setlock.html)-like command line tool (and Go library)
that takes a lock on an item in an AWS DynamoDB table and runs a command while holding it.
User-facing docs are in `README.md`.

## Layout

- Root package `setddblock` is the library: `locker.go` (the `sync.Locker`-style lock, heartbeat, lock lost
  handling), `dynamodb.go` (DynamoDB table creation and item operations), `options.go` (functional options).
- `cmd/setddblock/` is the CLI: flag parsing, running the wrapped command, exit codes and signal handling.
- `docker-compose.yaml` starts DynamoDB Local (port 8000) and dynamodb-admin for the integration tests.

## Commands

Tasks are defined in `Taskfile.yml` ([go-task](https://taskfile.dev)). Install with
`go install github.com/go-task/task/v3/cmd/task@latest`. Run `task` to list them.

| Task | What it does |
|---|---|
| `task test` | `go test -race -timeout 30s ./...`. Pass flags after `--`: `task test -- -run TestNormalizeArgs` |
| `task ddb:up` / `task ddb:down` | Start / stop DynamoDB Local with docker compose |
| `task test:integration` | Same tests with `DYNAMODB_LOCAL_ENDPOINT` set (default `http://localhost:8000`), so the DynamoDB tests run. Fails if DynamoDB Local is not reachable |
| `task lint` | golangci-lint with `.golangci.yaml` |
| `task check` | `lint` + `test:integration`. Run this before you say a change is done |

### Integration tests are skipped silently without DynamoDB Local

Tests that talk to DynamoDB (`locker_test.go`, `ttl_grace_test.go`) call `checkDDBLocalEndpoint`, which
**skips** the test when `DYNAMODB_LOCAL_ENDPOINT` is not set. `go test ./...` then passes without testing the
lock itself. CI sets the variable and runs DynamoDB Local as a service, so these tests do run there.
A second workflow (`.github/workflows/aws-emulator.yaml`) runs the same tests against
[AWS Emulator](https://docs.aws.amazon.com/emulator/latest/userguide/what-is-service.html), which serves HTTPS with
its own certificate and accepts only the credentials it generates at startup (see that workflow for the variables).
Locally, use `task ddb:up` then `task test:integration`; `task test` prints a note when they are skipped.
If port 8000 is already in use, run DynamoDB Local on another port and pass it, e.g.
`DYNAMODB_LOCAL_ENDPOINT=http://localhost:18000 task test:integration`.
A passing `task test` alone is not evidence that a change to `locker.go` or `dynamodb.go` works.

## CLI behavior follows setlock

The CLI's behavior is defined by setlock (daemontools; the `setlock` command on Linux). When deciding how a
flag, exit status or signal should behave, do what setlock does, and document any intentional difference
in `README.md`.

- `-n` / `-N` / `-x` / `-X` have setlock's meaning.
- When the command runs, setddblock exits with the command's exit status (128+N if killed by signal N).
- setddblock's own error codes and the signal forwarding rules are listed in `README.md`
  ("Exit status and signals"). Keep that section and `cmd/setddblock/main.go` in sync.

## Conventions

- Go version comes from `go.mod`. Do not lower it. CI tests the versions in `.github/workflows/test.yaml`.
- Use AWS SDK for Go v2 and `math/rand/v2` (`depguard` in `.golangci.yaml` rejects the old ones).
- Keep behavior changes covered by tests in the matching `*_test.go` file.
- Commit messages follow Conventional Commits, with a scope where it helps, e.g. `fix(cmd): ...`, `feat: ...`.

## Release (do not touch)

Releases are driven by [tagpr](https://github.com/Songmu/tagpr) and GoReleaser and are done by the maintainer.
The version comes from git tags only. Do not edit `CHANGELOG.md` by hand, and do not merge the tagpr release PR.
