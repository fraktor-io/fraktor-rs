//! crate の根と同じ名前の、根でないモジュール。同じ宣言は違反になる。
#[cfg(all(test, not(feature = "std")))]
extern crate std;
