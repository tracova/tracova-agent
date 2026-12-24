# Contributing

Bug reports and pull requests are welcome. For a larger change, open an issue first, so that we agree on the shape before you write it.

```bash
git clone https://github.com/tracova/tracova-agent && cd tracova-agent
gofmt -l . && go vet -tags remove_all_sd ./... && go test -race -tags remove_all_sd ./...
go test -tags docker -v ./test   # the image against real Postgres, Redis, Kafka and an application; needs Docker
./build.sh && docker build -t tracova/agent:test .
```

- **We package, we don't measure.** Numbers come from the OpenTelemetry Collector's receivers. A new source is an entry in `sources.go`.
- **Few numbers.** Every series counts towards somebody's quota. The test with Docker fails above 15 series for a server and 8 for a container.
- **No new setting** where a good default will do.
- **No open port, no remote configuration.**
- **Secrets** are never printed or put in an error. An error names the setting.
- Add a test, and a line to `CHANGELOG.md`.

## Updating the Collector

Its parts are pinned in `go.mod`, and several are still marked alpha: their settings and metrics change between versions. Move all of them together, read their changelog, and run the test with Docker.

`go.work` is committed so that Go does not pick up a workspace in a parent folder.

## Releasing

Add the version to `CHANGELOG.md` and the README's commands, merge to `main`, then:

```bash
git tag v0.2.0 && git push origin v0.2.0
```

The `ci` workflow tests, builds the image for amd64 and arm64, publishes and signs it, and creates the GitHub release.
