# Local verification

Files added include .github/workflows/test.yml, .gitignore, PROJECT.md, compose.yaml, demo.sh, go.mod, go.sum, main.go, main_test.go, results.jsonl, schema.sql, README.md, BENCHMARKS.md and RELEASE.md.

Local tests passed with `DISPOSABLE=yes go test -race -count=1 ./... && go vet ./...`. All three worker counts completed 1,000 jobs each with 1,000 receipts and zero retries. The separate crash demo needed two attempts for one receipt. See the README for limitations and commands. Hosted CI and remote pushes remain pending. Database checks used local PostgreSQL processes. Compose startup was not tested.

