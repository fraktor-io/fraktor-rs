use crate::spec::{Difference, LintSpec};

pub(crate) const SPEC: LintSpec = LintSpec {
  dir: "module-wiring",
  rules: &["module-wiring"],
  adaptations: &[],
  differences: &[
    Difference {
      case: "allow_comment_ok.rs",
      expected: &[("allow_comment_ok.rs", 6), ("allow_comment_ok.rs", 13), ("allow_comment_ok.rs", 15)],
      reason: "#1044 で抑制の仕組みを消した。旧 lint の許可（`#[allow]` 属性と許可コメント）は写さないので、旧 lint が許可していた箇所も違反になる",
    },
    Difference {
      case: "prelude_leaf_ok.rs",
      expected: &[("prelude_leaf_ok.rs", 5)],
      reason: "#1045 で prelude という名前の例外を外した。prelude という名前のモジュールも、ほかのモジュールと同じに判定する",
    },
    Difference {
      case: "prelude_reexport_ok.rs",
      expected: &[("prelude_reexport_ok.rs", 7), ("prelude_reexport_ok.rs", 12)],
      reason: "#1045 で prelude という名前の例外を外した。prelude という名前のモジュールも、ほかのモジュールと同じに判定する",
    },
  ],
};
