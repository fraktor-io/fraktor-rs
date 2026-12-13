//! 試験のファイルなので、ハーネスの宣言や cfg の形を問わない。
mod std_execution_host;

#[cfg(all(test, feature = "std"))]
pub(crate) use std_execution_host::StdExecutionHost;
