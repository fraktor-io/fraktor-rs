//! kernel の試験用の実行ホスト（ホストの試験のハーネス）は、`kernel/tests.rs` の下に置き、
//! `#[cfg(test)] mod tests;` で宣言する。宣言は違反にならない。
mod execution_host;

#[cfg(test)]
mod tests;
