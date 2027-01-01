//! Futures and streams that need no runtime: a replacement for parts of `futures-util` 0.3.
//! rattle_rt builds on the same `Stream`.
//!
//! There is no unsafe code, so nothing is pinned in place: a combinator keeps each future and stream
//! that it runs in a box of its own, and every one here is `Unpin`.

#[cfg(all(target_os = "linux", target_env = ""))]
mod add;
#[cfg(not(all(target_os = "linux", target_env = "")))]
#[path = "plain/add.rs"]
mod add;
#[cfg(all(target_os = "linux", target_env = ""))]
mod both;
#[cfg(not(all(target_os = "linux", target_env = "")))]
#[path = "plain/both.rs"]
mod both;
pub mod future;
#[doc(hidden)]
pub mod ready;
#[doc(hidden)]
pub mod slab;
#[cfg(all(target_os = "linux", target_env = ""))]
pub mod stream;
#[cfg(not(all(target_os = "linux", target_env = "")))]
#[path = "plain/stream.rs"]
pub mod stream;
#[cfg(test)]
mod tests;

pub use future::FutureExt;
pub use stream::{Stream, StreamExt};
