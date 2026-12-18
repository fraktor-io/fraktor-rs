// SPDX-License-Identifier: Apache-2.0
use syn::{
  Attribute, ItemType, ItemUse, PathArguments, Type, UseTree, Visibility,
  visit::{self, Visit},
};

use crate::{ast, check_context::CheckContext, rule::Rule, sink::Sink, source_file::SourceFile};

/// Forbids the backward-compatibility forms a restructuring leaves at an old path:
/// `#[deprecated]`, a same-name `pub type A = <path>::A;` alias, and a glob re-export.
pub(crate) struct NoCompatShim;

impl Rule for NoCompatShim {
  fn id(&self) -> &'static str {
    "no-compat-shim"
  }

  fn help(&self) -> &'static str {
    "Migrate every caller to the new path in the same change and delete the old item: no `#[deprecated]` item, no same-name `pub type` alias of the moved type, and no glob `pub use` re-export."
  }

  fn check(&self, file: &SourceFile, _cx: &CheckContext<'_>, sink: &mut Sink) {
    if let Some(ast) = file.ast() {
      ShimVisitor { sink }.visit_file(ast);
    }
  }
}

struct ShimVisitor<'a> {
  sink: &'a mut Sink,
}

impl<'ast> Visit<'ast> for ShimVisitor<'_> {
  fn visit_attribute(&mut self, attr: &'ast Attribute) {
    if attr.path().is_ident("deprecated") {
      self.sink.report(ast::start(attr), "`#[deprecated]` keeps an old API alive; migrate its callers and delete it");
    }
  }

  fn visit_item_type(&mut self, item: &'ast ItemType) {
    if exported(&item.vis) && is_same_name_alias(item) {
      self.sink.report(
        ast::start(item),
        format!("`type {}` re-exports the type of the same name under an old path; migrate callers to it", item.ident),
      );
    }
    visit::visit_item_type(self, item);
  }

  fn visit_item_use(&mut self, item: &'ast ItemUse) {
    if exported(&item.vis) && has_glob(&item.tree) {
      self.sink.report(
        ast::start(item),
        "a glob re-export hides which items it keeps alive; name each item or migrate callers",
      );
    }
    visit::visit_item_use(self, item);
  }
}

fn exported(vis: &Visibility) -> bool {
  match vis {
    | Visibility::Inherited => false,
    | Visibility::Public(_) => true,
    | Visibility::Restricted(restricted) => !restricted.path.is_ident("self"),
  }
}

fn has_glob(tree: &UseTree) -> bool {
  match tree {
    | UseTree::Glob(_) => true,
    | UseTree::Path(path) => has_glob(&path.tree),
    | UseTree::Group(group) => group.items.iter().any(has_glob),
    | UseTree::Name(_) | UseTree::Rename(_) => false,
  }
}

/// `type A = p::A;`. A generic alias such as `type Arc<T> = sync::Arc<T>;` is a
/// target-portability alias, not a shim, so a bound or forwarded argument is not flagged.
fn is_same_name_alias(item: &ItemType) -> bool {
  let Type::Path(target) = item.ty.as_ref() else { return false };
  let segments = &target.path.segments;
  target.qself.is_none()
    && item.generics.params.is_empty()
    && segments.len() >= 2
    && segments.last().is_some_and(|last| last.ident == item.ident && matches!(last.arguments, PathArguments::None))
}
