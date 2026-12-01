# Contributing to durable-recovery

Issues and pull requests are welcome.

## Before you open a pull request

- Open an issue first for anything larger than a small fix, so we can agree on the approach.
- Keep each pull request focused on one change.
- Run the same checks CI runs:

```sh
gofmt -l .
go vet ./...
go test -race ./...
```

`gofmt -l .` should print nothing. You need the Go version named in `go.mod`.

## Style

Follow the patterns already in the package. Formatting is whatever `gofmt` produces.

## Reporting security issues

Please don't open a public issue for a vulnerability. See [SECURITY.md](SECURITY.md).

## License

By contributing, you agree that your contributions are licensed under the [MIT License](LICENSE).
