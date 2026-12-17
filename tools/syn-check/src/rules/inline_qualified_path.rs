use syn::{
  Attribute, ExprPath, ExprStruct, Macro, PatStruct, PatTupleStruct, Path, PathSegment, QSelf, TypePath, VisRestricted,
  visit::{self, Visit},
};

use crate::{ast, check_context::CheckContext, rule::Rule, sink::Sink, source_file::SourceFile};

/// Forbids inline fully-qualified paths (such as `core::result::Result` or
/// `fraktor_actor_kernel::kernel::actor::supervision::ActorError`) outside
/// `use` declarations, attributes, visibility restrictions, and macro bodies.
///
/// Unlike `use-placement`, this rule checks every `.rs` file including `tests/`,
/// `examples/`, and `benches/`.
pub(crate) struct InlineQualifiedPath;

impl Rule for InlineQualifiedPath {
  fn id(&self) -> &'static str {
    "inline-qualified-path"
  }

  fn help(&self) -> &'static str {
    "Hoist the inline qualified path to a top-level `use` declaration at the top of the file or module and reference the imported item by its short name (using an alias only on name collision), without suppression comments."
  }

  fn check(&self, file: &SourceFile, _cx: &CheckContext<'_>, sink: &mut Sink) {
    let Some(ast) = file.ast() else {
      return;
    };
    let mut visitor = Visitor { sink };
    visitor.visit_file(ast);
  }
}

struct Visitor<'a> {
  sink: &'a mut Sink,
}

impl Visitor<'_> {
  fn check_path(&mut self, path: &Path) {
    let segments: Vec<String> = path.segments.iter().map(|seg| seg.ident.to_string()).collect();
    if is_forbidden_path(path.leading_colon.is_some(), &segments) {
      self.report(path, &segments);
    }
  }

  fn check_qself_trait_path(&mut self, qself: &QSelf, path: &Path) {
    if qself.position == 0 {
      return;
    }
    let end = qself.position.min(path.segments.len());
    let segments: Vec<String> = path.segments.iter().take(end).map(|seg| seg.ident.to_string()).collect();
    if is_forbidden_path(path.leading_colon.is_some(), &segments) {
      self.report(path, &segments);
    }
  }

  fn visit_segment_arguments<'ast>(&mut self, segments: impl IntoIterator<Item = &'ast PathSegment>) {
    for segment in segments {
      visit::visit_path_arguments(self, &segment.arguments);
    }
  }

  fn report(&mut self, path: &Path, segments: &[String]) {
    let prefix = if path.leading_colon.is_some() { "::" } else { "" };
    let rendered = format!("{prefix}{}", segments.join("::"));
    self.sink.report(
      ast::start(path),
      format!(
        "インライン完全修飾パス `{rendered}` は禁止です。ファイルまたはモジュール冒頭の `use` 宣言でインポートし、短い名前で参照してください"
      ),
    );
  }
}

impl<'ast> Visit<'ast> for Visitor<'_> {
  fn visit_attribute(&mut self, _attr: &'ast Attribute) {
    // Attributes such as `#[derive(core::fmt::Debug)]` or `#[cfg(...)]` are allowed.
  }

  fn visit_vis_restricted(&mut self, _vis: &'ast VisRestricted) {
    // Visibility paths such as `pub(in crate::kernel)` are allowed.
  }

  fn visit_macro(&mut self, mac: &'ast Macro) {
    // Macro invocation paths (e.g. `core::writeln!`, `fraktor_actor_port::define_execution_host!`)
    // are checked, while macro token bodies (`macro_rules!` and invocation arguments) are not parsed.
    self.check_path(&mac.path);
  }

  fn visit_type_path(&mut self, node: &'ast TypePath) {
    if let Some(qself) = &node.qself {
      visit::visit_qself(self, qself);
      self.check_qself_trait_path(qself, &node.path);
      self.visit_segment_arguments(&node.path.segments);
    } else {
      visit::visit_type_path(self, node);
    }
  }

  fn visit_expr_path(&mut self, node: &'ast ExprPath) {
    if let Some(qself) = &node.qself {
      visit::visit_qself(self, qself);
      self.check_qself_trait_path(qself, &node.path);
      self.visit_segment_arguments(&node.path.segments);
    } else {
      visit::visit_expr_path(self, node);
    }
  }

  fn visit_expr_struct(&mut self, node: &'ast ExprStruct) {
    if let Some(qself) = &node.qself {
      visit::visit_qself(self, qself);
      self.check_qself_trait_path(qself, &node.path);
      self.visit_segment_arguments(&node.path.segments);
      for field in &node.fields {
        visit::visit_field_value(self, field);
      }
      if let Some(rest) = &node.rest {
        visit::visit_expr(self, rest);
      }
    } else {
      visit::visit_expr_struct(self, node);
    }
  }

  fn visit_pat_struct(&mut self, node: &'ast PatStruct) {
    if let Some(qself) = &node.qself {
      visit::visit_qself(self, qself);
      self.check_qself_trait_path(qself, &node.path);
      self.visit_segment_arguments(&node.path.segments);
      for field in &node.fields {
        visit::visit_field_pat(self, field);
      }
    } else {
      visit::visit_pat_struct(self, node);
    }
  }

  fn visit_pat_tuple_struct(&mut self, node: &'ast PatTupleStruct) {
    if let Some(qself) = &node.qself {
      visit::visit_qself(self, qself);
      self.check_qself_trait_path(qself, &node.path);
      self.visit_segment_arguments(&node.path.segments);
      for pat in &node.elems {
        visit::visit_pat(self, pat);
      }
    } else {
      visit::visit_pat_tuple_struct(self, node);
    }
  }

  fn visit_path(&mut self, path: &'ast Path) {
    self.check_path(path);
    visit::visit_path(self, path);
  }
}

fn is_forbidden_path(leading_colon: bool, segments: &[String]) -> bool {
  if segments.is_empty() {
    return false;
  }
  if leading_colon {
    return true;
  }
  let first = segments[0].as_str();
  if segments.len() >= 2 && is_crate_root_prefix(first) {
    return true;
  }
  if segments.len() >= 3 && is_module_segment(first) && is_module_segment(segments[1].as_str()) {
    return true;
  }
  false
}

fn is_crate_root_prefix(segment: &str) -> bool {
  matches!(segment, "core" | "alloc" | "std" | "crate") || segment.starts_with("fraktor_")
}

fn is_module_segment(segment: &str) -> bool {
  if matches!(segment, "Self" | "super" | "self") {
    return false;
  }
  segment.chars().next().is_some_and(|ch| ch.is_ascii_lowercase() || ch == '_')
}
