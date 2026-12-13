//! 自動検出を無効にした crate の、唯一の根。試験用の宣言は通る。
#[cfg(all(test, not(feature = "std")))]
extern crate std;

mod lib;
mod main;

fn main() {}
