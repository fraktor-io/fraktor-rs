//! Cargo が自動検出する bin の根（`src/bin/<名前>/main.rs`）。試験用の宣言は通る。
#[cfg(all(test, not(feature = "std")))]
extern crate std;

fn main() {}
