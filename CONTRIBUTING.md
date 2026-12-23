# Contributing

Issues and pull requests are welcome.

1. Fork the repository and create a branch from `main`.
2. Keep the change focused; add or update tests next to the code you touch.
3. Run the checks before opening a pull request:

   ```bash
   go build ./...
   go vet ./...
   go test -race ./...
   ```

4. Describe what changed and why in the pull request.

Transport tests use in-process protocol fakes, so no external services are needed.
Security issues: see [SECURITY.md](SECURITY.md), do not open a public issue.
