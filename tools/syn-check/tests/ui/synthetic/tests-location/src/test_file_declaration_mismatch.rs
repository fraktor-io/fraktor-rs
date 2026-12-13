//! 別のファイルの試験モジュールの宣言に見えて、そうでないもの。
#[cfg(test)]
mod helper;

#[cfg(all(test, feature = "std"))]
mod recorder_test {}

#[cfg(not(test))]
mod std_execution_host;

#[cfg(any(test, not(target_has_atomic = "64")))]
mod id_allocator;

// 試験のファイルを指していても、試験でないビルドに組み込む cfg なら違反。
#[cfg(not(test))]
mod tests;

#[cfg(any(test, feature = "testing"))]
mod shared_test;

#[cfg(not(test))]
#[path = "test_file_declaration_mismatch_test.rs"]
mod tests;
