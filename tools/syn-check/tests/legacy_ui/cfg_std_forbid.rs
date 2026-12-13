use crate::spec::{Difference, LintSpec};

pub(crate) const SPEC: LintSpec = LintSpec {
  dir: "cfg-std-forbid",
  rules: &["cfg-std-forbid"],
  adaptations: &[],
  differences: &[Difference {
    case: "core_allow.rs",
    expected: &[("core_allow.rs", 4)],
    reason: "#1044 で抑制の仕組みを消した。旧 lint の許可（`#[allow]` 属性と許可コメント）は写さないので、旧 lint が許可していた箇所も違反になる",
  }],
};
