// SPDX-License-Identifier: Apache-2.0
use std::path::Path;

use proc_macro2::{Ident, TokenStream, TokenTree};
use syn::{
  Attribute, ExprPath, ExprStruct, Item, Lit, LitStr, Macro, Type,
  ext::IdentExt,
  visit::{self, Visit},
};

use crate::{
  ast, check_context::CheckContext, paths, position::Position, rule::Rule, sink::Sink, source_file::SourceFile,
};

pub(crate) const ID: &str = "generic-exception-usage";

/// The names of the generic exceptions that §3.3 of the porting guide replaces by domain errors.
const GENERIC: [&str; 2] = ["IllegalArgumentException", "IllegalStateException"];

/// The Rust name of the generic state error in `fraktor-actor-kernel` (#3038).
const GENERIC_ERROR: &str = "IllegalStateError";

/// The crate group with an `IllegalStateError` of its own, the typed error of the IO stages.
const GENERIC_ERROR_EXEMPT: [&str; 2] = ["crates", "stream"];

/// The table of the upstream exception classes. Its strings are the data of the event filter, not errors.
/// Constructor calls in this file still count. Both the current path and the top-level testkit target path
/// (#3505) are listed so `syn checker at the base` accepts the move.
const STRING_TAG_EXEMPT: [&str; 2] = [
  "crates/actor/testkit/src/event_filter/cause_hierarchy.rs",
  "crates/actor-testkit/bundle/src/event_filter/cause_hierarchy.rs",
];

/// Rejects each string tag of `IllegalArgumentException` and `IllegalStateException`, and each constructor of these
/// types and of `IllegalStateError`, in the production code under `crates/` (#3040).
pub(crate) struct GenericExceptionUsage;

impl Rule for GenericExceptionUsage {
  fn id(&self) -> &'static str {
    ID
  }

  fn help(&self) -> &'static str {
    "Return a typed domain error for this failure (docs/guides/porting-and-design.md, section 3.3)."
  }

  fn check(&self, file: &SourceFile, _cx: &CheckContext<'_>, sink: &mut Sink) {
    if !paths::is_production_crate_source(file.path()) {
      return;
    }
    if let Some(ast) = file.ast()
      && !ast.attrs.iter().any(ast::is_literal_cfg_test)
    {
      let string_tags = !STRING_TAG_EXEMPT.iter().any(|exempt| file.path().ends_with(Path::new(exempt)));
      let generic_error = !paths::has_dirs(file.path(), GENERIC_ERROR_EXEMPT);
      Checker { sink, string_tags, generic_error }.visit_file(ast);
    }
  }
}

struct Checker<'a> {
  sink: &'a mut Sink,
  string_tags: bool,
  generic_error: bool,
}

impl Checker<'_> {
  fn generic_name(&self, ident: &Ident) -> Option<&'static str> {
    let ident = ident.unraw();
    let error = self.generic_error.then_some(GENERIC_ERROR);
    GENERIC.into_iter().chain(error).find(|name| ident == name)
  }

  fn string_tag(&mut self, literal: &LitStr) {
    let value = literal.value();
    if self.string_tags
      && let Some(name) = GENERIC.into_iter().find(|name| value.starts_with(name))
    {
      self.sink.report(
        literal.span().start().into(),
        format!("the string tag `{name}` stands for a typed error; return a domain error (#3040)"),
      );
    }
  }

  fn constructor(&mut self, position: Position, name: &str) {
    self.sink.report(position, format!("`{name}` creates a generic exception; return a domain error (#3040)"));
  }

  /// syn does not parse the body of a macro, so this looks for string literals and `<Name>::<function>`.
  fn macro_tokens(&mut self, tokens: TokenStream) {
    let tokens: Vec<_> = tokens.into_iter().collect();
    for (index, token) in tokens.iter().enumerate() {
      match token {
        | TokenTree::Group(group) => self.macro_tokens(group.stream()),
        | TokenTree::Literal(literal) => {
          if let Lit::Str(literal) = Lit::new(literal.clone()) {
            self.string_tag(&literal);
          }
        },
        | TokenTree::Ident(ident) => {
          if let (Some(name), Some([TokenTree::Punct(first), TokenTree::Punct(second), TokenTree::Ident(function)])) =
            (self.generic_name(ident), tokens.get(index + 1..index + 4))
            && first.as_char() == ':'
            && second.as_char() == ':'
          {
            self.constructor(ident.span().start().into(), &format!("{name}::{function}"));
          }
        },
        | TokenTree::Punct(_) => {},
      }
    }
  }
}

impl<'ast> Visit<'ast> for Checker<'_> {
  fn visit_item(&mut self, item: &'ast Item) {
    if !ast::item_attrs(item).iter().any(ast::is_literal_cfg_test) {
      visit::visit_item(self, item);
    }
  }

  /// Doc comments and other attributes hold no error value.
  fn visit_attribute(&mut self, _attribute: &'ast Attribute) {}

  fn visit_lit_str(&mut self, literal: &'ast LitStr) {
    self.string_tag(literal);
  }

  fn visit_macro(&mut self, item: &'ast Macro) {
    self.macro_tokens(item.tokens.clone());
  }

  /// Also finds a constructor that is passed as a function, such as `map_err(IllegalStateException::new)`.
  fn visit_expr_path(&mut self, path: &'ast ExprPath) {
    let idents: Vec<_> = path.path.segments.iter().map(|segment| &segment.ident).collect();
    if let Some(Type::Path(owner)) = path.qself.as_ref().map(|qself| &*qself.ty)
      && let Some(name) = owner.path.segments.last().and_then(|segment| self.generic_name(&segment.ident))
      && let Some(function) = idents.last()
    {
      self.constructor(ast::start(path), &format!("{name}::{function}"));
    } else if let [.., owner, function] = idents.as_slice()
      && let Some(name) = self.generic_name(owner)
    {
      self.constructor(ast::start(path), &format!("{name}::{function}"));
    } else if let Some(name) = idents.last().and_then(|ident| self.generic_name(ident)) {
      self.constructor(ast::start(path), name);
    }
    visit::visit_expr_path(self, path);
  }

  fn visit_expr_struct(&mut self, expr: &'ast ExprStruct) {
    if let Some(name) = expr.path.segments.last().and_then(|segment| self.generic_name(&segment.ident)) {
      self.constructor(ast::start(&expr.path), &format!("{name} {{ .. }}"));
    }
    visit::visit_expr_struct(self, expr);
  }
}
