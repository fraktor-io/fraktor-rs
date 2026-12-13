//! 自動検出を無効にした crate では、根と同じ名前でも普通のモジュール。同じ宣言は違反になる。
#[cfg(all(test, not(feature = "std")))]
extern crate std;
