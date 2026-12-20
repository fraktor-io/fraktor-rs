use std::collections::HashSet;

use heck::ToSnakeCase;
use quote::ToTokens;
use serde::Deserialize;
use syn::{
  Ident, Visibility,
  visit::{self, Visit},
};
use type_file_name_domain::{Finding, Severity, classify, wrong_name};

use crate::{
  ast, check_context::CheckContext, paths, position::Position, remediation::Remediation, report::Report, rule::Rule,
  sink::Sink, source_file::SourceFile, violation::Violation,
};

pub(crate) const TYPE_FILE_NAME_ID: &str = "type-file-name";
pub(crate) const TYPE_FILE_NAME_HELP: &str = "Use the full snake_case type name for the file, including any prefix shared with its parent module. Update the module declaration and callers.";

/// Allows one public struct, enum, or trait per file. Ported from the old
/// `type-per-file-lint` (`multiple_type_definitions`).
pub(crate) struct TypePerFile;

impl Rule for TypePerFile {
  fn id(&self) -> &'static str {
    "type-per-file"
  }

  fn help(&self) -> &'static str {
    "Move each extra public `struct`, `enum`, or `trait` into its own `snake_case` file, declare it as a child module in the parent, and update callers directly without compatibility re-export shims or suppression comments."
  }

  fn check(&self, file: &SourceFile, _cx: &CheckContext<'_>, sink: &mut Sink) {
    let records = public_types(file);
    for (index, record) in records.iter().enumerate().skip(1) {
      let list: Vec<_> = records[..=index].iter().map(TypeRecord::describe).collect();
      sink.report(
        record.at,
        format!(
          "構造体・列挙型・トレイトはファイルごとに1つまでにしてください。このファイルでは既に {} が定義されています。検出された型一覧: {}",
          records[0].describe(),
          list.join(", ")
        ),
      );
    }
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum ConfiguredSeverity {
  Warn,
  Error,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TypeFileNamePolicy {
  severity: ConfiguredSeverity,
}

impl TypeFileNamePolicy {
  pub(crate) fn check(&self, file: &SourceFile, report: &mut Report) {
    let severity = match self.severity {
      | ConfiguredSeverity::Warn => Severity::Warn,
      | ConfiguredSeverity::Error => Severity::Error,
    };
    let leaf = file.path().file_name().unwrap_or_default().as_encoded_bytes();
    for record in public_types(file) {
      let name = record.name.strip_prefix("r#").unwrap_or(&record.name);
      let expected = format!("{}.rs", name.to_snake_case());
      let findings = match classify(wrong_name(leaf, expected.as_bytes()), severity) {
        | Finding::Clean => continue,
        | Finding::Warning => &mut report.warnings,
        | Finding::Error => &mut report.violations,
      };
      findings.push(Violation {
        rule: TYPE_FILE_NAME_ID.to_string(),
        path: file.path().to_path_buf(),
        position: record.at,
        message: format!("Move public {} to `{expected}`.", record.describe()),
        help: Remediation::from_non_empty(TYPE_FILE_NAME_HELP),
      });
    }
  }
}

fn public_types(file: &SourceFile) -> Vec<TypeRecord> {
  if paths::is_test_or_build_output(file.path()) {
    return Vec::new();
  }
  let Some(ast) = file.ast() else {
    return Vec::new();
  };
  let mut collector = Collector::default();
  collector.visit_file(ast);
  collector.records
}

struct TypeRecord {
  name: String,
  kind: &'static str,
  at: Position,
}

impl TypeRecord {
  fn describe(&self) -> String {
    format!("`{}` ({})", self.name, self.kind)
  }
}

#[derive(Default)]
struct Collector {
  // Mutually exclusive cfg declarations with the same name in one scope count once.
  seen: HashSet<(Vec<String>, String)>,
  scope: Vec<String>,
  blocks: usize,
  records: Vec<TypeRecord>,
}

impl Collector {
  fn record<T: ToTokens>(&mut self, vis: &Visibility, ident: &Ident, kind: &'static str, node: &T) {
    if !matches!(vis, Visibility::Public(_)) {
      return;
    }
    let name = ident.to_string();
    if self.seen.insert((self.scope.clone(), name.clone())) {
      self.records.push(TypeRecord { name, kind, at: ast::decl_start(node) });
    }
  }
}

impl<'ast> Visit<'ast> for Collector {
  fn visit_item_mod(&mut self, node: &'ast syn::ItemMod) {
    self.scope.push(node.ident.to_string());
    visit::visit_item_mod(self, node);
    self.scope.pop();
  }

  fn visit_block(&mut self, node: &'ast syn::Block) {
    // ブロックごとに別のスコープにする。別の関数にある同名の型を 1 つに数えないため。
    self.blocks += 1;
    self.scope.push(format!("{{{}}}", self.blocks));
    visit::visit_block(self, node);
    self.scope.pop();
  }

  fn visit_item_struct(&mut self, node: &'ast syn::ItemStruct) {
    self.record(&node.vis, &node.ident, "struct", node);
    visit::visit_item_struct(self, node);
  }

  fn visit_item_enum(&mut self, node: &'ast syn::ItemEnum) {
    self.record(&node.vis, &node.ident, "enum", node);
    visit::visit_item_enum(self, node);
  }

  fn visit_item_trait(&mut self, node: &'ast syn::ItemTrait) {
    self.record(&node.vis, &node.ident, "trait", node);
    visit::visit_item_trait(self, node);
  }
}
