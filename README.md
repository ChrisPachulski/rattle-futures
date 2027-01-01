<h1 align="center">rattle_futures</h1>

<p align="center">
  <em>A future needs somebody to poll it. That needn't be a runtime.</em>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/license-MIT-111111?style=flat-square" alt="License: MIT">
  <img src="https://img.shields.io/badge/dependencies-none-111111?style=flat-square" alt="Dependencies: none">
  <img src="https://img.shields.io/badge/Rattle%20build-not%20proved-111111?style=flat-square" alt="Rattle build: not proved">
</p>

Joining ten futures, or running a stream four at a time, has nothing to do with sockets or timers. So nothing here asks which
runtime you use, or whether you have one.

`rattle_futures` has futures and streams that need no runtime, for [Rattle](https://github.com/anthropics/rattle) and Rust, with no dependencies
and no `unsafe`. It replaces parts of [futures-util](https://github.com/rust-lang/futures-rs) 0.3.34 under the same names.

## Features

- **Futures**: `FutureExt` with `boxed`, `shared`, `catch_unwind`, `now_or_never`; and `join_all`.
- **Streams**: `Stream`, and `StreamExt` with `next`, `map`, `chain`, `buffered`, `collect`; and `iter`, `once`, `pending`, `poll_fn`,
  `unfold`.

## Quick start

With Bazel, in your `MODULE.bazel`:

```starlark
bazel_dep(name = "rattle")
local_path_override(module_name = "rattle", path = "/path/to/rattle/rattle")

bazel_dep(name = "rattle_futures")
local_path_override(module_name = "rattle_futures", path = "../rattle-futures")
```

and `"@rattle_futures//:rattle_futures"` in the `deps` of your crate. `rattle` is the `rattle/` folder of a checkout of
[Rattle](https://github.com/anthropics/rattle) whose compiler is built; to build here, set its path in this repository's
`MODULE.bazel` too.

With cargo (Rust 2024 edition; tested with 1.96): `rattle_futures = { path = "../rattle-futures" }`.

```rust
use rattle_futures::{FutureExt, StreamExt, stream};

let sums = stream::iter(1..4).map(|n| async move { n * 10 }).buffered(2).collect::<Vec<i32>>();
assert_eq!(sums.now_or_never(), Some(vec![10, 20, 30]));
```

## How it works

`join_all` and `buffered` keep each future in a box of its own. Up to 30 are polled all together. With more, or
with a `limit` above 30, a future is polled once at the start, and then only when it was woken.

```mermaid
%%{init: {"flowchart": {"defaultRenderer": "elk"}} }%%
flowchart TD
    many[/"join_all(futures) or stream.buffered(limit)"/] --> slots["a box for each future"]
    slots --> few{"more than 30, or a limit above 30?"}
    few -->|"no"| all["each poll polls all that still run"]
    few -->|"yes"| ready["Ready: a queue of those that were woken"]
    ready --> some["each poll polls only these"]
    all --> out(["the outputs, in the order of the futures"])
    some --> out
    class many source
    class slots,all,ready,some step
    class few choice
    class out output
    classDef source fill:#2a4858,stroke:#00f0ff,color:#e0e0e0
    classDef step fill:#1a1a2a,stroke:#8888cc,color:#c0c0c0
    classDef choice fill:#3a3a1a,stroke:#ffcc00,color:#e0e0e0
    classDef output fill:#1a3a2a,stroke:#00ff88,color:#e0e0e0
```

## What was tested

- 10 unit tests under rustc (`cargo test`). 9 of them run and pass under Rattle (`bazel test //:rattle_futures_test`);
  the tenth catches a panic, and in Rattle a panic ends the program.
- 5 tests in `oracle/` against futures-util 0.3.34, all passing: among them 40,000 generated programs of futures and
  streams that both crates run step by step. One of the 5, which shares a future between threads, runs `rattle_futures`
  alone. Run them with `cd oracle && cargo test --release`.
- `bench/` prints the same checksum when rustc and when Rattle compiled it. No speed is claimed here.

## Proof status

Not proved: the crate is built with `proved = False` and has no contracts. A proved build with Rattle at commit
`3237c149` stops with 2 errors, at the declarations of `StreamExt::next` and `StreamExt::buffered`: Rattle doesn't take
their bounds on a trait's generic method. What lies behind those errors is unknown.

## Limits

- Everything else of futures-util is missing: `select`, channels, sinks, `FuturesUnordered`, I/O and so on.
- A combinator keeps each future and stream that it runs in a box of its own (`next` borrows its stream), where
  futures-util pins them in place.
- `catch_unwind` does not ask for `UnwindSafe`, and never catches anything under Rattle.
- All the results above are from x86-64 Linux. No other platform is claimed to work.

## Credits

The names, signatures and behaviour are those of futures-rs by Alex Crichton and the Tokio authors, and short parts are
close to its source. Its MIT notice is in `NOTICE`. The rest is under the MIT License in `LICENSE`.
