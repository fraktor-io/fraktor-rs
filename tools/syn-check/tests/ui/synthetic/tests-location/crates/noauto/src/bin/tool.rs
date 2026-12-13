//! 自動検出を無効にした crate では、`src/bin/` の下も根にならない。同じ宣言は違反になる。
#[cfg(all(test, not(feature = "std")))]
extern crate std;

fn main() {}
