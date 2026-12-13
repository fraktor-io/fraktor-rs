//! 明示した bin と同じ名前なので、Cargo はこれをターゲットにしない。同じ宣言は違反になる。
#[cfg(all(test, not(feature = "std")))]
extern crate std;

fn main() {}
