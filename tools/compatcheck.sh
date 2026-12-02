#!/usr/bin/env bash
# Backward compatibility check of the segment log on-disk format.
#
# Builds a small log with the code of an EARLIER commit (default ba60d5f, the
# first commit of internal/seglog), then opens copies of it with the CURRENT code
# and with the earlier code, and prints what each did. Nothing is committed or
# left behind: the earlier commit is checked out in a temporary git worktree and
# the probe for the current tree is built from a temporary directory that is
# removed on exit. Usage: tools/compatcheck.sh [commit]
set -eu
old=${1:-ba60d5f}
root=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d)
cleanup() {
	git -C "$root" worktree remove --force "$tmp/old" >/dev/null 2>&1 || true
	rm -rf "$root/cmd/zzcompat" "$tmp"
}
trap cleanup EXIT

git -C "$root" worktree add --detach "$tmp/old" "$old" >/dev/null 2>&1
echo "earlier commit: $(git -C "$tmp/old" log --oneline -1)"

# Writer: 40 batches of 5 records into a log with 4 KiB segments (3 segments).
gen=$(cat <<'EOF'
package main

import (
	"fmt"
	"os"

	"streamforge/internal/record"
	"streamforge/internal/seglog"
	"streamforge/internal/vfs"
)

func main() {
	cfg := seglog.DefaultConfig()
	cfg.SegmentBytes, cfg.IndexIntervalBytes = 4096, 512
	l, _, err := seglog.Open(vfs.OS{}, os.Args[1], cfg)
	if err != nil {
		panic(err)
	}
	for i := 0; i < 40; i++ {
		recs := make([]record.Record, 5)
		for j := range recs {
			n := i*5 + j
			recs[j] = record.Record{Timestamp: int64(1000 + n), Key: []byte(fmt.Sprintf("k%d", n)), Value: []byte(fmt.Sprintf("v%03d-xxxxxxxxxxxxxxxxxxxxxxxx", n))}
		}
		raw, err := record.Encode(record.NewBatch(recs, record.None))
		if err != nil {
			panic(err)
		}
		if _, _, err := l.Append(raw, int64(5000+i), uint64(i+1)); err != nil {
			panic(err)
		}
	}
	if err := l.Sync(); err != nil {
		panic(err)
	}
	fmt.Println("written: segments", l.SegmentCount(), "end offset", l.EndOffset())
	l.Close()
}
EOF
)

# Reader: opens a log directory, counts the records it can decode, then scrubs.
# With the argument "fail" it uses FailOnCorrupt; otherwise the default, which
# truncates at the first damaged batch.
probe=$(cat <<'EOF'
package main

import (
	"fmt"
	"os"

	"streamforge/internal/record"
	"streamforge/internal/seglog"
	"streamforge/internal/vfs"
)

func main() {
	cfg := seglog.DefaultConfig()
	cfg.SegmentBytes, cfg.IndexIntervalBytes = 4096, 512
	if len(os.Args) > 2 && os.Args[2] == "fail" {
		cfg.OnCorrupt = seglog.FailOnCorrupt
	}
	l, rep, err := seglog.Open(vfs.OS{}, os.Args[1], cfg)
	fmt.Printf("  open: err=%v\n  report: %+v\n", err, rep)
	if err != nil {
		return
	}
	n, off := 0, l.StartOffset()
	for off < l.EndOffset() {
		data, next, err := l.Read(off, 1<<20)
		if err != nil || next == off {
			break
		}
		for len(data) > 0 {
			b, k, err := record.Decode(data)
			if err != nil {
				fmt.Println("  decode error:", err)
				return
			}
			n += len(b.Records)
			data = data[k:]
		}
		off = next
	}
	fmt.Printf("  end offset %d, records readable %d\n", l.EndOffset(), n)
}
EOF
)

mkdir -p "$tmp/old/cmd/zzcompat" "$tmp/old/cmd/zzprobe" "$root/cmd/zzcompat"
printf '%s\n' "$gen" >"$tmp/old/cmd/zzcompat/main.go"
printf '%s\n' "$probe" >"$tmp/old/cmd/zzprobe/main.go"
printf '%s\n' "$probe" >"$root/cmd/zzcompat/main.go"

(cd "$tmp/old" && go build -buildvcs=false -p 1 -o "$tmp/gen" ./cmd/zzcompat && go build -buildvcs=false -p 1 -o "$tmp/probe-old" ./cmd/zzprobe)
(cd "$root" && go build -buildvcs=false -p 1 -o "$tmp/probe-new" ./cmd/zzcompat)

"$tmp/gen" "$tmp/log"
echo "files: $(ls "$tmp/log" | tr '\n' ' ')"
cp -r "$tmp/log" "$tmp/a"; cp -r "$tmp/log" "$tmp/b"; cp -r "$tmp/log" "$tmp/c"
echo "== earlier code reopens its own log (control)"
"$tmp/probe-old" "$tmp/a" fail
echo "== current code, FailOnCorrupt"
"$tmp/probe-new" "$tmp/b" fail
echo "== current code, default recovery (truncates at the first damaged batch)"
"$tmp/probe-new" "$tmp/c"
echo "   files left after default recovery: $(ls -s "$tmp/c" | tr '\n' ' ')"
