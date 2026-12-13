// SPDX-License-Identifier: Apache-2.0

//! Production caller index for `internal-pub-fn`.
//!
//! Scans non-test production source files and records call and path references
//! outside `#[cfg(test)]` items. Each key caps its stored sites once two
//! distinct files have been recorded, keeping memory bounded while remaining
//! exact for single-file callers and self-recursion checks.

use std::{
  collections::{HashMap, HashSet},
  fs,
  path::{Path, PathBuf},
};

use proc_macro2::{TokenStream, TokenTree};
use syn::{
  Attribute, ExprMethodCall, ExprPath, ImplItem, Item, ItemImpl, ItemMod, ItemUse, Macro, UseTree,
  visit::{self, Visit},
};

use crate::{pub_api::has_cfg_test, source_file::SourceFile, workspace::Workspace};

/// A candidate `pub fn` inside an internal or non-facade module.
#[derive(Debug, Clone)]
pub(crate) struct Candidate {
  pub(crate) file: PathBuf,
  pub(crate) start_line: usize,
  pub(crate) end_line: usize,
  pub(crate) kind: FnKind,
}

#[derive(Debug, Clone)]
pub(crate) enum FnKind {
  Free { name: String },
  Method { owner: Option<String>, name: String },
  AssocFn { owner: Option<String>, name: String },
}

impl FnKind {
  pub(crate) fn display_name(&self) -> String {
    match self {
      | Self::Free { name } => name.clone(),
      | Self::Method { owner: Some(ty), name } | Self::AssocFn { owner: Some(ty), name } => format!("{ty}::{name}"),
      | Self::Method { owner: None, name } | Self::AssocFn { owner: None, name } => name.clone(),
    }
  }
}

/// Recorded reference sites for a single symbol key.
///
/// Once two distinct files reference the key, every candidate file is
/// guaranteed to have at least one caller outside its own body.
#[derive(Default, Debug)]
struct SiteSet {
  many_files: bool,
  sites: Vec<(PathBuf, usize)>,
}

impl SiteSet {
  fn insert(&mut self, file: &Path, line: usize) {
    if self.many_files {
      return;
    }
    if let Some((first_file, _)) = self.sites.first()
      && first_file.as_path() != file
    {
      self.many_files = true;
      self.sites.clear();
      return;
    }
    if !self.sites.iter().any(|(_, existing)| *existing == line) {
      self.sites.push((file.to_path_buf(), line));
    }
  }

  fn has_outside(&self, def_file: &Path, start_line: usize, end_line: usize) -> bool {
    if self.many_files {
      return true;
    }
    self.sites.iter().any(|(file, line)| file.as_path() != def_file || !(start_line..=end_line).contains(line))
  }
}

/// Index of production (non-test) call and path references across a set of files.
#[derive(Default, Debug)]
pub(crate) struct CallerIndex {
  method_calls: HashMap<String, SiteSet>,
  path_refs: HashMap<String, SiteSet>,
  qualified_refs: HashMap<(String, String), SiteSet>,
  self_qualified_refs: HashMap<(PathBuf, String), HashSet<usize>>,
  macro_idents: HashMap<String, SiteSet>,
  macro_method_calls: HashMap<String, SiteSet>,
}

impl CallerIndex {
  pub(crate) fn from_files(files: &[PathBuf], workspace: &Workspace) -> Self {
    let mut index = Self::default();
    for path in files {
      let Some(source) = workspace.source(path) else {
        continue;
      };
      index.index_file(&source);
    }
    index
  }

  pub(crate) fn has_external_caller(&self, candidate: &Candidate) -> bool {
    let file = candidate.file.as_path();
    let start = candidate.start_line;
    let end = candidate.end_line;
    match &candidate.kind {
      | FnKind::Free { name } => {
        has_site(&self.path_refs, name, file, start, end) || has_site(&self.macro_idents, name, file, start, end)
      },
      | FnKind::Method { owner, name } => {
        has_site(&self.method_calls, name, file, start, end)
          || has_site(&self.macro_method_calls, name, file, start, end)
          || has_self_site(&self.self_qualified_refs, file, name, start, end)
          || owner
            .as_ref()
            .is_some_and(|ty| has_qualified_site(&self.qualified_refs, ty, name, file, start, end))
      },
      | FnKind::AssocFn { owner, name } => {
        has_self_site(&self.self_qualified_refs, file, name, start, end)
          || match owner {
            | Some(ty) => has_qualified_site(&self.qualified_refs, ty, name, file, start, end),
            | None => has_site(&self.path_refs, name, file, start, end),
          }
      },
    }
  }

  fn index_file(&mut self, source: &SourceFile) {
    let Some(ast) = source.ast() else {
      return;
    };
    if has_cfg_test(&ast.attrs) {
      return;
    }
    let canonical = canonical_path(source.path());
    let aliases = collect_use_aliases(&ast.items);
    let mut visitor = RefVisitor { file: &canonical, aliases: &aliases, index: self };
    visitor.visit_file(ast);
  }
}

pub(crate) fn canonical_path(path: &Path) -> PathBuf {
  fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

fn has_site(
  map: &HashMap<String, SiteSet>,
  key: &str,
  def_file: &Path,
  start_line: usize,
  end_line: usize,
) -> bool {
  map.get(key).is_some_and(|set| set.has_outside(def_file, start_line, end_line))
}

fn has_qualified_site(
  map: &HashMap<(String, String), SiteSet>,
  qualifier: &str,
  name: &str,
  def_file: &Path,
  start_line: usize,
  end_line: usize,
) -> bool {
  map
    .get(&(qualifier.to_string(), name.to_string()))
    .is_some_and(|set| set.has_outside(def_file, start_line, end_line))
}

fn has_self_site(
  map: &HashMap<(PathBuf, String), HashSet<usize>>,
  def_file: &Path,
  name: &str,
  start_line: usize,
  end_line: usize,
) -> bool {
  map
    .get(&(def_file.to_path_buf(), name.to_string()))
    .is_some_and(|lines| lines.iter().any(|line| !(start_line..=end_line).contains(line)))
}

struct RefVisitor<'a> {
  file: &'a Path,
  aliases: &'a HashMap<String, String>,
  index: &'a mut CallerIndex,
}

impl RefVisitor<'_> {
  fn record_qualified(&mut self, qualifier: &str, name: String, line: usize) {
    if qualifier == "Self" {
      self.index.self_qualified_refs.entry((self.file.to_path_buf(), name)).or_default().insert(line);
      return;
    }
    let resolved = self.aliases.get(qualifier).map(String::as_str).unwrap_or(qualifier);
    self.index.qualified_refs.entry((resolved.to_string(), name)).or_default().insert(self.file, line);
  }

  fn scan_macro_tokens(&mut self, stream: TokenStream) {
    let tokens: Vec<TokenTree> = stream.into_iter().collect();
    for (idx, token) in tokens.iter().enumerate() {
      match token {
        | TokenTree::Group(group) => self.scan_macro_tokens(group.stream()),
        | TokenTree::Ident(ident) => {
          let name = ident.to_string();
          let line = ident.span().start().line;
          self.index.macro_idents.entry(name.clone()).or_default().insert(self.file, line);
          if idx >= 1 && is_punct(&tokens[idx - 1], '.') {
            self.index.macro_method_calls.entry(name.clone()).or_default().insert(self.file, line);
          }
          if idx >= 3
            && is_punct(&tokens[idx - 1], ':')
            && is_punct(&tokens[idx - 2], ':')
            && let TokenTree::Ident(prev) = &tokens[idx - 3]
          {
            self.record_qualified(&prev.to_string(), name, line);
          }
        },
        | _ => {},
      }
    }
  }
}

impl<'ast> Visit<'ast> for RefVisitor<'_> {
  fn visit_item(&mut self, item: &'ast Item) {
    if has_cfg_test(crate::ast::item_attrs(item)) {
      return;
    }
    visit::visit_item(self, item);
  }

  fn visit_item_mod(&mut self, item_mod: &'ast ItemMod) {
    if has_cfg_test(&item_mod.attrs) {
      return;
    }
    visit::visit_item_mod(self, item_mod);
  }

  fn visit_item_impl(&mut self, item_impl: &'ast ItemImpl) {
    if has_cfg_test(&item_impl.attrs) {
      return;
    }
    visit::visit_item_impl(self, item_impl);
  }

  fn visit_impl_item(&mut self, item: &'ast ImplItem) {
    let attrs: &[Attribute] = match item {
      | ImplItem::Const(x) => &x.attrs,
      | ImplItem::Fn(x) => &x.attrs,
      | ImplItem::Type(x) => &x.attrs,
      | ImplItem::Macro(x) => &x.attrs,
      | _ => &[],
    };
    if has_cfg_test(attrs) {
      return;
    }
    visit::visit_impl_item(self, item);
  }

  fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
    let name = call.method.to_string();
    let line = call.method.span().start().line;
    self.index.method_calls.entry(name).or_default().insert(self.file, line);
    visit::visit_expr_method_call(self, call);
  }

  fn visit_expr_path(&mut self, expr_path: &'ast ExprPath) {
    let segments: Vec<String> = expr_path.path.segments.iter().map(|seg| seg.ident.to_string()).collect();
    if let Some(last) = segments.last() {
      let line = expr_path.path.segments.last().map_or(0, |seg| seg.ident.span().start().line);
      self.index.path_refs.entry(last.clone()).or_default().insert(self.file, line);
      if segments.len() >= 2 {
        self.record_qualified(&segments[segments.len() - 2], last.clone(), line);
      }
    }
    visit::visit_expr_path(self, expr_path);
  }

  fn visit_macro(&mut self, mac: &'ast Macro) {
    self.scan_macro_tokens(mac.tokens.clone());
    visit::visit_macro(self, mac);
  }
}

fn is_punct(token: &TokenTree, ch: char) -> bool {
  matches!(token, TokenTree::Punct(p) if p.as_char() == ch)
}

fn collect_use_aliases(items: &[Item]) -> HashMap<String, String> {
  let mut aliases = HashMap::new();
  for item in items {
    if let Item::Use(ItemUse { attrs, tree, .. }) = item
      && !has_cfg_test(attrs)
    {
      collect_tree_aliases(tree, &mut aliases);
    }
  }
  aliases
}

fn collect_tree_aliases(tree: &UseTree, aliases: &mut HashMap<String, String>) {
  match tree {
    | UseTree::Path(path) => collect_tree_aliases(&path.tree, aliases),
    | UseTree::Group(group) => {
      for item in &group.items {
        collect_tree_aliases(item, aliases);
      }
    },
    | UseTree::Rename(rename) => {
      let alias = rename.rename.to_string();
      if alias != "_" {
        aliases.insert(alias, rename.ident.to_string());
      }
    },
    | UseTree::Name(_) | UseTree::Glob(_) => {},
  }
}
