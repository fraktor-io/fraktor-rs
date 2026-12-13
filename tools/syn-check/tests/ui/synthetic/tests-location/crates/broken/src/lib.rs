//! `cargo metadata` が失敗する crate。根を確かめられないので、試験用の宣言は通さず、失敗として報告する。
#[cfg(all(test, not(feature = "std")))]
extern crate std;
