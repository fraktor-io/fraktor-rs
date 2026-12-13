//! 試験のビルドかどうかで有無が変わる cfg は、複合の形や別の書き方でも違反になる（#958）。
#[cfg(all(test, feature = "std"))]
fn with_std() {}

#[cfg(all(feature = "std", test))]
fn reordered() {}

#[cfg(any(test, feature = "testing"))]
fn testing() {}

#[cfg(not(test))]
fn production() {}

#[cfg(not(not(test)))]
fn double_negation() {}

#[cfg( test )]
fn spaced() {}

#[cfg(all(
    test,
    unix,
))]
fn multiline() {}

#[cfg(any(not(test), not(unix)))]
fn production_or_elsewhere() {}

// 次の 4 つは test で有無が変わらないので、違反にならない。
#[cfg(all(unix, not(feature = "std")))]
fn unrelated() {}

#[cfg(any(test, not(test)))]
fn always() {}

#[cfg(feature = "test")]
fn feature_named_test() {}

#[cfg_attr(test, derive(Debug))]
struct Traced;

// 真偽の定数（`cfg(true)`、`cfg(false)`）も、ほかの設定と同じに解く。`any(test, true)` は常に成り立つ。
#[cfg(all(test, true))]
fn with_true() {}

#[cfg(any(test, true))]
fn always_true() {}

#[cfg(any(test, false))]
fn test_or_false() {}

// 述語として読めない cfg は、test を含むなら違反にする。
#[cfg(all(test, a::b))]
fn unreadable() {}

#[cfg(all(unix, a::b))]
fn unreadable_without_test() {}

// 未知の関数形式（`cfg_version` の `version("1.42")` など）は、引数を読まず 1 つの設定として扱う。
#[cfg(any(test, not(test), version("1.42")))]
fn always_with_version() {}

#[cfg(all(test, version("1.42")))]
fn test_with_version() {}
