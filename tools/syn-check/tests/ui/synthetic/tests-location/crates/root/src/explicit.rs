//! Cargo.toml の `[[bin]]` が path で根に指定したファイル。試験用の宣言は通る。
#[cfg(all(test, not(feature = "std")))]
extern crate std;

fn main() {}
