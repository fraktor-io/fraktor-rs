//! 別のファイルを指す試験モジュールの宣言は、cfg が複合でも違反にならない。
#[cfg(all(test, feature = "test-support"))]
mod death_pact_supervision_mbt_test;

#[cfg(test)]
mod transition_test;

#[cfg(test)]
pub(crate) mod shared_test;

#[cfg(all(test, unix))]
#[path = "test_file_declarations_test.rs"]
mod tests;

#[cfg(all(test, feature = "std"))]
mod tests;
