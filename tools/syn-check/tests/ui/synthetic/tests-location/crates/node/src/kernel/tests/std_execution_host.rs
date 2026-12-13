//! 試験のビルドが組み込む実行ホスト。`tests` ディレクトリの下なので試験のファイル。
pub(crate) struct StdExecutionHost;

#[cfg(not(test))]
impl StdExecutionHost {
    fn unused() {}
}
