use std::collections::HashSet;

use heck::ToSnakeCase;
use quote::ToTokens;
use syn::{
  Ident, Visibility,
  visit::{self, Visit},
};
use type_file_name_domain::wrong_name;

use crate::{
  ast, check_context::CheckContext, paths, position::Position, rule::Rule, sink::Sink, source_file::SourceFile,
};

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

pub(crate) struct TypeFileName;

impl Rule for TypeFileName {
  fn id(&self) -> &'static str {
    "type-file-name"
  }

  fn help(&self) -> &'static str {
    "Use the full snake_case type name for the file, including any prefix shared with its parent module. Update the module declaration and callers."
  }

  fn default_enabled(&self) -> bool {
    false
  }

  fn check(&self, file: &SourceFile, _cx: &CheckContext<'_>, sink: &mut Sink) {
    let leaf = file.path().file_name().unwrap_or_default().as_encoded_bytes();
    for record in public_types(file) {
      let name = record.name.strip_prefix("r#").unwrap_or(&record.name);
      let expected = format!("{}.rs", name.to_snake_case());
      if wrong_name(leaf, expected.as_bytes()) {
        sink.report(record.at, format!("Move public {} to `{expected}`.", record.describe()));
      }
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
