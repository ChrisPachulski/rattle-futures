//! Futures and streams that need no runtime: a replacement for parts of `futures-util` 0.3.
//! rattle_rt builds on the same `Stream`.
//!
//! There is no unsafe code, so nothing is pinned in place: a combinator keeps each future and stream
//! that it runs in a box of its own, and every one here is `Unpin`.

pub mod future;
#[doc(hidden)]
pub mod ready;
#[doc(hidden)]
pub mod slab;
pub mod stream;
#[cfg(test)]
mod tests;

pub use future::FutureExt;
pub use stream::{Stream, StreamExt};
