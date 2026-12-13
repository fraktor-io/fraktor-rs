//! 本番ファイルの内部属性の cfg も、試験のビルドかどうかで有無が変わるなら違反になる。
#![cfg(all(test, feature = "std"))]

fn helper() {}
