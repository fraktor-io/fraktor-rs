//! 名前が `.` で始まるファイルを、Cargo は bin として列挙しない。同じ宣言は違反になる。
#[cfg(all(test, not(feature = "std")))]
extern crate std;

fn main() {}
