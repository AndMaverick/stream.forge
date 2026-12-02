#!/usr/bin/env bash
# Reproduces every number the dossier and STATUS.md quote about the tree:
# hygiene checks, source and test line counts, test results and per package
# line coverage. Run from the repository root. Output goes to measurements/.
# Uses `go test -p 1` because the tests start real servers and processes.
set -u
cd "$(dirname "$0")/.."
out=${MEASURE_OUT:-measurements}
mkdir -p "$out"
fail=0

echo "== environment"
{
  echo "date: $(date -u +%FT%TZ)"
  echo "go: $(go version)"
  echo "commit: $(git rev-parse --short HEAD)  dirty files: $(git status --porcelain | wc -l)"
  echo "cpus: $(nproc)  load: $(cut -d' ' -f1-3 /proc/loadavg)"
} | tee "$out/environment.txt"

echo "== build, vet, gofmt"
go build ./... || fail=1
go vet ./... || fail=1
test -z "$(gofmt -l .)" || { echo "gofmt differences:"; gofmt -l .; fail=1; }

echo "== no em dash, no third party modules"
if grep -rIl $'\xe2\x80\x94' --exclude-dir=.git --exclude-dir=measurements . ; then echo "em dash found"; fail=1; fi
if grep -q '^require' go.mod; then echo "go.mod has dependencies"; fail=1; else echo "go.mod: no dependencies"; fi

echo "== source measurements"
go run ./tools/measure > "$out/source.json" || fail=1
grep -A3 -E '"(source|test)": \{' "$out/source.json" | head -12

echo "== tests with coverage (go test -p 1 -cover)"
# The exit status of go test itself decides, not what its output happens to
# contain: a pipeline reports only its last command, so read PIPESTATUS.
go test -p 1 -count=1 -cover ./... 2>&1 | grep -v '^{' | tee "$out/test-cover.txt"
[ "${PIPESTATUS[0]}" -eq 0 ] || { echo "go test failed"; fail=1; }
grep -E '^(FAIL|---)' "$out/test-cover.txt" && fail=1

if [ "${COVER_MERGED:-0}" = 1 ]; then
  echo "== statement coverage, merged across packages (COVER_MERGED=1; runs the suite a second time)"
  go test -p 1 -count=1 -coverpkg=./... -coverprofile="$out/cover.out" ./... > /dev/null 2>&1 || { echo "merged coverage run failed"; fail=1; }
  go tool cover -func="$out/cover.out" | tail -1 | tee "$out/cover-total.txt"
fi

echo "== test counts"
grep -E '"(test_functions|fuzz_targets)"' "$out/source.json" | head

exit $fail
