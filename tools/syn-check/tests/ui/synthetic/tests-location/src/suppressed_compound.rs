//! 抑制のコメントを新しく足しても、試験だけの処理は通らない。
fn send() {
    // syn-check: allow(tests-location) -- 試験だけが読む記録を呼ぶ
    #[cfg(all(test, feature = "std"))]
    tests::record();
}

// syn-check: allow(tests-location, module-wiring) -- 数え上げ
#[cfg(test)]
pub(crate) mod counts;
