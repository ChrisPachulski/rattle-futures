#!/bin/bash
# Builds the three programs and times them. Run it on x86-64 Linux, in this folder:
#   RATTLE=/path/to/rattle/rattle OUT=/some/folder ./run.sh build
#   OUT=/some/folder ./run.sh measure > raw.txt
set -eu
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$OUT"
if [ "$1" = build ]; then
    (cd "$here/.." && bazel --output_base="$OUT/bazel-futures" build --override_module=rattle="$RATTLE" ${DISK:+--disk_cache=$DISK} //bench:bench_futures)
    install -m 755 "$here/../bazel-bin/bench/bench_futures" "$OUT/futures-ours-rattle"
    export CARGO_TARGET_DIR=$OUT/cargo
    (cd "$here" && cargo build --release) && install -m 755 "$CARGO_TARGET_DIR/release/bench_futures" "$OUT/futures-ours-rustc"
    (cd "$here/original" && cargo build --release) && install -m 755 "$CARGO_TARGET_DIR/release/bench_futures_original" "$OUT/futures-original-rustc"
    exit
fi
# Other programs that take the same arguments can stand in OUT too, as futures-NAME. They are named in EXTRA.
for run in 1 2 3 4 5 6 7; do
    for what in join select join_all-10 join_all-1000 buffered-4 buffered-100 items; do
        for program in original-rustc ours-rustc ours-rattle ${EXTRA:-}; do
            echo "$run $what $program $("$OUT/futures-$program" $what 15)"
        done
    done
done
