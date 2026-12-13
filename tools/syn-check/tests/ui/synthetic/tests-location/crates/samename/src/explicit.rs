//! `[[bin]]` の path で明示した根。試験用の宣言は通る。
#[cfg(all(test, not(feature = "std")))]
extern crate std;

fn main() {}
