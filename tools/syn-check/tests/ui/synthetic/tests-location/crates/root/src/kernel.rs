//! crate の根でないファイルの同じ宣言は違反になる。
#[cfg(all(test, not(feature = "std")))]
extern crate std;
