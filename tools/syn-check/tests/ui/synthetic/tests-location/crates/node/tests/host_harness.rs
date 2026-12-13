//! ホストで流す試験のハーネス（`crates/<crate>/tests/`）は試験のファイルなので、cfg の形を問わない。
#![cfg(feature = "std")]

#[cfg(all(test, feature = "std"))]
fn helper() {}

#[cfg(not(test))]
fn production_only() {}
