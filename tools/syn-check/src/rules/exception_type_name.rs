// SPDX-License-Identifier: Apache-2.0
use std::path::Path;

use exception_type_name_domain::{Verdict, judge};
use syn::{
  Attribute, Ident, Item,
  ext::IdentExt,
  visit::{self, Visit},
};

use crate::{
  ast, check_context::CheckContext, paths, remediation::Remediation, rule::Rule, sink::Sink, source_file::SourceFile,
};

pub(crate) const ID: &str = "exception-type-name";

/// Warns on each production `struct`, `enum`, and `type` under `crates/` whose name ends in `Exception` (#3038).
pub(crate) struct ExceptionTypeName;

impl Rule for ExceptionTypeName {
  fn id(&self) -> &'static str {
    ID
  }

  fn help(&self) -> &'static str {
    "Rename the type to `<Stem>Error`, migrate every caller in the same change, and leave no type alias under the old name."
  }

  /// The existing names are reported on every run but do not block a change until they are all renamed.
  fn warn_only(&self) -> bool {
    true
  }

  fn check(&self, file: &SourceFile, _cx: &CheckContext<'_>, sink: &mut Sink) {
    if !is_crate_source(file.path()) || paths::is_test_or_build_output(file.path()) || has_tests_dir(file.path()) {
      return;
    }
    if let Some(ast) = file.ast()
      && !ast.attrs.iter().any(is_cfg_test)
    {
      Checker { sink }.visit_file(ast);
    }
  }
}

struct Checker<'a> {
  sink: &'a mut Sink,
}

impl<'ast> Visit<'ast> for Checker<'_> {
  fn visit_item(&mut self, item: &'ast Item) {
    if ast::item_attrs(item).iter().any(is_cfg_test) {
      return;
    }
    if let Some((ident, kind)) = checked_name(item) {
      let name = ident.unraw().to_string();
      if let Verdict::Rename { stem_len } = judge(name.as_bytes()) {
        let stem = &name[..stem_len];
        self.sink.report_with_help(
          ident.span().start().into(),
          format!("`{name}` ({kind}) has a Scala-style name; rename to {stem}Error (#3038)"),
          Remediation::from_non_empty(format!(
            "Rename `{name}` to `{stem}Error`, migrate every caller in the same change, and leave no type alias under the old name."
          )),
        );
      }
    }
    visit::visit_item(self, item);
  }
}

fn checked_name(item: &Item) -> Option<(&Ident, &'static str)> {
  match item {
    | Item::Struct(item) => Some((&item.ident, "struct")),
    | Item::Enum(item) => Some((&item.ident, "enum")),
    | Item::Type(item) => Some((&item.ident, "type alias")),
    | _ => None,
  }
}

/// Only the literal `#[cfg(test)]`. `tests-location` already rejects every other test-only item in a production file.
fn is_cfg_test(attr: &Attribute) -> bool {
  attr.path().is_ident("cfg") && attr.parse_args::<Ident>().is_ok_and(|option| option == "test")
}

/// Whether the path has a `src` directory somewhere below a `crates` directory.
fn is_crate_source(path: &Path) -> bool {
  let mut components = path.components().map(|component| component.as_os_str());
  components.any(|name| name == "crates") && components.any(|name| name == "src")
}

/// Whether a `tests` directory is on the path. Unlike `paths::is_under_tests_dir`, `tests/ui` counts:
/// its fixtures are not production debt.
fn has_tests_dir(path: &Path) -> bool {
  path.components().any(|component| component.as_os_str() == "tests")
}
