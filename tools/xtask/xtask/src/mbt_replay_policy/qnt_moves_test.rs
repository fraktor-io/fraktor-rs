// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::qnt_imports::resolve_import_path;

#[test]
fn canonicalizes_import_paths_while_detecting_semantic_and_alias_changes() {
  let before = r#"
// spec-kind: impl
module m {
  import helper(N = 3).* as h from "./helper"
  val x = 1
}
"#;
  let moved = r#"
// spec-kind: impl
module m {
  import helper(N = 3).* as h from "../interface/helper_contract"
  val x = 1
}
"#;
  let changed_val = r#"
// spec-kind: impl
module m {
  import helper(N = 3).* as h from "../interface/helper_contract"
  val x = 2
}
"#;
  let changed_alias = r#"
// spec-kind: impl
module m {
  import helper(N = 3).* as h2 from "../interface/helper_contract"
  val x = 1
}
"#;

  let can_before = canonicalize_file("crates/demo/specs/m.qnt", before).unwrap();
  let can_moved = canonicalize_file("crates/demo/specs/impl/m_impl.qnt", moved).unwrap();
  let can_val = canonicalize_file("crates/demo/specs/impl/m_impl.qnt", changed_val).unwrap();
  let can_alias = canonicalize_file("crates/demo/specs/impl/m_impl.qnt", changed_alias).unwrap();

  assert_eq!(can_before.tokens, can_moved.tokens);
  assert_eq!(can_before.imports, vec!["crates/demo/specs/helper.qnt"]);
  assert_eq!(can_moved.imports, vec!["crates/demo/specs/interface/helper_contract.qnt"]);
  assert_ne!(can_before.tokens, can_val.tokens);
  assert_ne!(can_before.tokens, can_alias.tokens);
}

#[test]
fn fails_closed_on_uncomparable_quint_syntax_and_escaping_imports() {
  assert!(canonicalize_file("crates/demo/specs/a.qnt", "module a { /* unterminated").is_none());
  assert!(canonicalize_file("crates/demo/specs/a.qnt", "module a { val s = \"unterminated }").is_none());
  assert!(canonicalize_file("crates/demo/specs/a.qnt", "module a {\r val x = 1 }").is_none());
  assert!(canonicalize_file("crates/demo/specs/a.qnt", "module a { val x = from \"./foo\" }").is_none());
  assert!(resolve_import_path("crates/demo/specs/a.qnt", "../../../../outside").is_none());
  assert!(resolve_import_path("crates/demo/specs/a.qnt", "/abs/path").is_none());
}
