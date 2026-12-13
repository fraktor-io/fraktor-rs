use crate::spec::{Difference, LintSpec};

pub(crate) const SPEC: LintSpec = LintSpec {
  dir: "mod-file",
  rules: &["mod-file"],
  adaptations: &[],
  differences: &[Difference {
    case: "allowed_override.rs",
    expected: &[("auxiliary/suppressed/mod.rs", 1)],
    reason: "#1044 で抑制の仕組みを消した。旧 lint の許可（`#[allow]` 属性と許可コメント）は写さないので、旧 lint が許可していた箇所も違反になる",
  }],
};
