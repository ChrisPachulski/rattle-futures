<h1 align="center">rattle-futures</h1>

<p align="center"><em>A future needs somebody to poll it. That needn't be a runtime.</em></p>

Joining ten futures, or running a stream four at a time, has nothing to do with sockets or timers. So nothing here asks which runtime you use,
or whether you have one.

rattle-futures has the futures and streams of [futures-util](https://crates.io/crates/futures-util) (compared with 0.3.34) that need no runtime,
for Rattle, and depends on nothing but std. Their results are proved: `join_all` gives each future's own output, in order.

```rust
use rattle_futures::future::{Either, join, select};
use rattle_futures::{FutureExt, StreamExt, stream};

let sums = stream::iter(1..4).map(|n| async move { n * 10 }).buffered(2).collect::<Vec<i32>>();
assert_eq!(sums.now_or_never(), Some(vec![10, 20, 30]));

let both = join(async { 1 }, async { "one" });
assert_eq!(both.now_or_never(), Some((1, "one")));

let first = select(std::future::pending::<u8>(), std::future::ready(2));
assert!(matches!(first.now_or_never(), Some(Either::Right((2, _)))));
```

## Quick start

It is for x86-64 Linux, like [Rattle](https://github.com/anthropics/rattle) itself. In `MODULE.bazel`:

```python
bazel_dep(name = "rattle_futures")
git_override(
    module_name = "rattle_futures",
    remote = "https://github.com/ChrisPachulski/rattle-futures.git",
    branch = "main",  # or pin it: commit = "..."
)
```

and in `BUILD.bazel`, `"@rattle_futures//:rattle_futures"` among the `deps`. Bazel reads overrides only
from the module that you build, so yours needs one for `rattle` too, as in this repository's `MODULE.bazel`.
Change the path of `rattle` to your checkout of it.

With cargo: `rattle_futures = { git = "https://github.com/ChrisPachulski/rattle-futures" }`.

## How it works

`join_all`, `join` and `buffered` keep each future in a box of its own. Up to 30 are polled all together. With more, or with a
`limit` above 30, a future is polled once at the start, and then only when it was woken.

```mermaid
%%{init: {"flowchart": {"defaultRenderer": "elk"}} }%%
flowchart TD
    many["join_all(futures), stream.buffered(limit)"] --> slots["a box for each future"]
    slots -->|"up to 30"| all["each poll polls all that still run"]
    slots -->|"more"| ready["a queue of those that were woken"]
    ready --> some["each poll polls only these"]
    all --> out["the outputs, in the order of the futures"]
    some --> out
    class many source
    class slots,all,ready,some step
    class out output
    classDef source fill:#2a4858,stroke:#00f0ff,color:#e0e0e0
    classDef step fill:#1a1a2a,stroke:#8888cc,color:#c0c0c0
    classDef output fill:#1a3a2a,stroke:#00ff88,color:#e0e0e0
```

| | |
|---|---|
| `future` | `join`, `join_all`, `select` with `Either`, `ready`, `pending` |
| `FutureExt` | `boxed`, `shared`, `catch_unwind`, `now_or_never` |
| `stream` | `Stream`, `iter`, `once`, `pending`, `poll_fn`, `unfold` |
| `StreamExt` | `next`, `map`, `chain`, `buffered`, `collect` |

## Tests

```sh
bazel test //:rattle_futures_test    # the unit tests, built by Rattle
cargo test                           # the same, built by rustc
(cd oracle && cargo test --release)  # against the real crate
```

| | Passed |
|---|---|
| Unit tests, Rattle | 10 of 10 |
| Unit tests, rustc | 11 of 11: one more, which catches a panic |
| Oracle, rustc | 7 of 7: 40,000 generated programs of futures and streams, and 60,000 of `join` and `select`, which both crates run step by step |

One of the oracle's 7 shares a future between threads and runs this crate alone, and one compares `src/plain/` with the `.rt` files. Run
with Rattle at commit `3237c1496`, Bazel 9.4.0 and rustc 1.96.1. [bench/RESULTS.md](bench/RESULTS.md) has timings.

## Proof status

`bazel build` proves this library, with no axiom and nothing left out. All of it has no undefined behaviour, as far as Rattle's own
assumptions hold (see its docs). These have contracts in terms of [specs/Lib.antt](specs/Lib.antt). "By its own rules" means by the
`reaches` that the future's type states, and likewise for streams, whose trait has a `gives`.

| | What is proved |
|---|---|
| `join_all` | There is one output for each future of the iterator, in the same order, and each is one that its own future gave by its own rules. |
| `join` | The same for two futures. |
| `select` | The output is one that the future it names gave. The other future comes back, and is still pending. |
| `buffered` | Each output is that of the first future that is left, in the stream's order. It ends only when the stream has ended and no future is left. There are never more futures than the limit. |
| `next`, `collect` | The item is the stream's next one. All items were added in order, until the stream ended. |
| `map`, `chain`, `iter`, `once`, `pending`, `poll_fn`, `unfold` | What a poll gives, from what the inner stream, iterator, future or function gave. |

A stream or future that states no rules of its own gets nothing from this but the order, as most types of std state none.

Not proved: that a future which was woken is polled again, that a task is woken when it should be, that anything ends, and the results of
`shared`, `catch_unwind`, `now_or_never`. The tests cover those.

Cargo builds `src/plain/`, a copy of the `.rt` files without the contracts. Only `add.rs`, one line long, differs.

## Limits

- There are no `FuturesUnordered`, `buffer_unordered`, `join3`, `try_join`, `select_all`, macros, channels, sinks or I/O, and of streams
  only the methods above.
- A combinator keeps each future and stream that it runs in a box of its own, where futures-util pins them in place. So `join`, and streams of
  cheap items, are slower. `select` and `next` need no box, as they ask for `Unpin` like the originals.
- `catch_unwind` does not ask for `UnwindSafe`, and never catches anything under Rattle, where a panic ends the program.

## Licence and credits

MIT, and the Apache License 2.0 for two specs: see [LICENSE](LICENSE). The names and behaviour are those of futures-rs by Alex Crichton and the Tokio authors, and short parts are close to
its source. The specs of `join` and `select` are adapted from rattle-async by Matt Holmes, under the Apache License 2.0, in
[LICENSE-APACHE](LICENSE-APACHE). See [NOTICE](NOTICE). Rattle is a separate project under the Apache License 2.0.
