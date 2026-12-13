use crate::spec::{Difference, LintSpec};

pub(crate) const SPEC: LintSpec = LintSpec {
  dir: "type-per-file",
  rules: &["type-per-file"],
  adaptations: &[],
  differences: &[Difference {
    case: "allow_attribute.rs",
    expected: &[("allow_attribute.rs", 9)],
    reason: "#1044 で抑制の仕組みを消した。旧 lint の許可（`#[allow]` 属性と許可コメント）は写さないので、旧 lint が許可していた箇所も違反になる",
  }],
};
