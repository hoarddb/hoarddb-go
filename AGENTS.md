# Working on hoarddb-go

The Go driver for hoardDB. **To use the driver in a program, read `skills/hoarddb-go/SKILL.md` instead.** This page is for changing the driver.

## Where things are

| Path | Holds |
|---|---|
| `ring/` | the driver: the client, buckets, stores, retries |
| `hoarddbwire/`, `internal/` | frames, codecs and the test server |
| `examples/` | one runnable program per store type |
| `handbook/` | how the protocol and its errors work |

## Check your change

```bash
go vet ./...
go test -short ./...
```

Tests that need a server start one from `HOARDDB_SERVER_BIN`, the path of a built `hoarddb-server`:

```bash
HOARDDB_SERVER_BIN=/path/to/hoarddb-server go test ./...
```

## Rules

- Licence: Apache-2.0. Every source file starts with the header the others have. Never import code from the hoardDB server, which has another licence.
- A bug fix comes with a test that fails without it.
- Errors name the thing and say how to fix it. Pass the server's message through unchanged.
- One line per change a user can see goes in `CHANGELOG.md`, under Unreleased.
- Every example runs twice against a server, and stays under 60 lines.

## Do not edit by hand

- The parts of `skills/hoarddb-go/SKILL.md` between `BEGIN GENERATED` and `END GENERATED`. They are shared by all the drivers.
- `testdata/` and `handbook/`. The drivers of every language share them, and a change breaks the others.

## Sending a change

This repository is a copy of a directory in hoardDB's own source tree. Open an issue or a pull request here; a maintainer applies it there and it comes back with the next copy.
