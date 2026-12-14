// SPDX-License-Identifier: Apache-2.0

//! Production caller index for `internal-pub-fn`.
//!
//! Scans non-test production source files and records call and path references
//! outside `#[cfg(test)]` items. Each key caps its stored sites once two
//! distinct files have been recorded, keeping memory bounded while remaining
//! exact for single-file callers and self-recursion checks.

use std::{
  collections::{HashMap, HashSet, VecDeque},
  fs,
  path::{Path, PathBuf},
};

use proc_macro2::{TokenStream, TokenTree};
use syn::{
  Arm, Attribute, Block, Expr, ExprMethodCall, ExprPath, FieldValue, ImplItem, Item, ItemImpl, ItemMod, ItemType,
  ItemUse, Macro, Stmt, UseTree,
  visit::{self, Visit},
};

use crate::{
  ast::{expr_attrs, item_attrs, stmt_attrs},
  pub_api::{has_cfg_test, impl_target_ident},
  source_file::SourceFile,
  workspace::Workspace,
};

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
  /// Reverse map of `type Alias = Target`: target -> alias names.
  type_aliases_by_target: HashMap<String, Vec<String>>,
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
          || owner.as_deref().is_some_and(|ty| self.has_qualified_or_aliased_site(ty, name, file, start, end))
      },
      | FnKind::AssocFn { owner, name } => {
        has_self_site(&self.self_qualified_refs, file, name, start, end)
          || match owner.as_deref() {
            | Some(ty) => self.has_qualified_or_aliased_site(ty, name, file, start, end),
            | None => has_site(&self.path_refs, name, file, start, end),
          }
      },
    }
  }

  fn has_qualified_or_aliased_site(&self, owner: &str, name: &str, file: &Path, start: usize, end: usize) -> bool {
    if has_qualified_site(&self.qualified_refs, owner, name, file, start, end) {
      return true;
    }
    let Some(direct_aliases) = self.type_aliases_by_target.get(owner) else {
      return false;
    };
    let mut visited = HashSet::new();
    visited.insert(owner);
    let mut queue: VecDeque<&str> = direct_aliases.iter().map(String::as_str).collect();
    let mut steps = 0usize;
    while let Some(alias) = queue.pop_front() {
      if steps >= 32 || !visited.insert(alias) {
        continue;
      }
      steps += 1;
      if has_qualified_site(&self.qualified_refs, alias, name, file, start, end) {
        return true;
      }
      if let Some(next_aliases) = self.type_aliases_by_target.get(alias) {
        queue.extend(next_aliases.iter().map(String::as_str));
      }
    }
    false
  }

  fn record_type_alias(&mut self, alias: &str, target: &str) {
    if alias == target {
      return;
    }
    let entry = self.type_aliases_by_target.entry(target.to_string()).or_default();
    if !entry.iter().any(|existing| existing == alias) {
      entry.push(alias.to_string());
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
    let root_scope = collect_scope_bindings(&ast.items, true, self);
    let mut visitor = RefVisitor { file: &canonical, scopes: vec![root_scope], impl_owners: Vec::new(), index: self };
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

#[derive(Debug, Clone)]
struct UseBinding {
  qualifier: Option<String>,
  name: String,
}

#[derive(Default, Debug)]
struct ScopeBindings {
  is_module: bool,
  uses: HashMap<String, UseBinding>,
  type_aliases: HashMap<String, String>,
}

struct RefVisitor<'a> {
  file: &'a Path,
  scopes: Vec<ScopeBindings>,
  impl_owners: Vec<Option<String>>,
  index: &'a mut CallerIndex,
}

impl RefVisitor<'_> {
  fn lookup_use(&self, ident: &str) -> Option<UseBinding> {
    for scope in self.scopes.iter().rev() {
      if let Some(binding) = scope.uses.get(ident) {
        return Some(binding.clone());
      }
      if scope.is_module {
        break;
      }
    }
    None
  }

  fn lookup_type_alias(&self, ident: &str) -> Option<&str> {
    for scope in self.scopes.iter().rev() {
      if let Some(target) = scope.type_aliases.get(ident) {
        return Some(target.as_str());
      }
      if scope.is_module {
        break;
      }
    }
    None
  }

  fn resolve_type_name(&self, name: &str) -> String {
    let mut current = name.to_string();
    for _ in 0..8 {
      if let Some(binding) = self.lookup_use(&current)
        && binding.name != current
      {
        current = binding.name;
        continue;
      }
      if let Some(target) = self.lookup_type_alias(&current)
        && target != current
      {
        current = target.to_string();
        continue;
      }
      break;
    }
    current
  }

  fn record_qualified(&mut self, qualifier: &str, name: String, line: usize) {
    if qualifier == "Self" {
      self.index.self_qualified_refs.entry((self.file.to_path_buf(), name.clone())).or_default().insert(line);
      if let Some(Some(owner)) = self.impl_owners.last() {
        self.index.qualified_refs.entry((owner.clone(), name)).or_default().insert(self.file, line);
      }
      return;
    }
    let resolved = self.resolve_type_name(qualifier);
    self.index.qualified_refs.entry((resolved, name)).or_default().insert(self.file, line);
  }

  fn record_single_path_ref(&mut self, ident: &str, line: usize) {
    if let Some(binding) = self.lookup_use(ident) {
      self.index.path_refs.entry(binding.name.clone()).or_default().insert(self.file, line);
      if let Some(qualifier) = binding.qualifier {
        self.record_qualified(&qualifier, binding.name, line);
      }
      return;
    }
    self.index.path_refs.entry(ident.to_string()).or_default().insert(self.file, line);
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
          if let Some(binding) = self.lookup_use(&name) {
            self.index.macro_idents.entry(binding.name.clone()).or_default().insert(self.file, line);
            if let Some(qualifier) = binding.qualifier {
              self.record_qualified(&qualifier, binding.name, line);
            }
          }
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
    if has_cfg_test(item_attrs(item)) {
      return;
    }
    visit::visit_item(self, item);
  }

  fn visit_item_mod(&mut self, item_mod: &'ast ItemMod) {
    if has_cfg_test(&item_mod.attrs) {
      return;
    }
    if let Some((_, items)) = &item_mod.content {
      let scope = collect_scope_bindings(items, true, self.index);
      self.scopes.push(scope);
      visit::visit_item_mod(self, item_mod);
      self.scopes.pop();
    }
  }

  fn visit_item_impl(&mut self, item_impl: &'ast ItemImpl) {
    if has_cfg_test(&item_impl.attrs) {
      return;
    }
    let owner = impl_target_ident(&item_impl.self_ty).map(|ty| self.resolve_type_name(&ty));
    self.impl_owners.push(owner);
    visit::visit_item_impl(self, item_impl);
    self.impl_owners.pop();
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

  fn visit_block(&mut self, block: &'ast Block) {
    let block_scope = collect_block_bindings(&block.stmts, self.index);
    if let Some(scope) = block_scope {
      self.scopes.push(scope);
      visit::visit_block(self, block);
      self.scopes.pop();
    } else {
      visit::visit_block(self, block);
    }
  }

  fn visit_stmt(&mut self, stmt: &'ast Stmt) {
    if has_cfg_test(stmt_attrs(stmt)) {
      return;
    }
    visit::visit_stmt(self, stmt);
  }

  fn visit_expr(&mut self, expr: &'ast Expr) {
    if has_cfg_test(expr_attrs(expr)) {
      return;
    }
    visit::visit_expr(self, expr);
  }

  fn visit_arm(&mut self, arm: &'ast Arm) {
    if has_cfg_test(&arm.attrs) {
      return;
    }
    visit::visit_arm(self, arm);
  }

  fn visit_field_value(&mut self, field_value: &'ast FieldValue) {
    if has_cfg_test(&field_value.attrs) {
      return;
    }
    visit::visit_field_value(self, field_value);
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
      if segments.len() == 1 {
        self.record_single_path_ref(last, line);
      } else {
        self.index.path_refs.entry(last.clone()).or_default().insert(self.file, line);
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

fn is_type_like_ident(ident: &str) -> bool {
  ident.chars().next().is_some_and(char::is_uppercase)
}

fn collect_scope_bindings(items: &[Item], is_module: bool, index: &mut CallerIndex) -> ScopeBindings {
  let mut scope = ScopeBindings { is_module, ..ScopeBindings::default() };
  for item in items {
    collect_item_binding(item, &mut scope, index);
  }
  scope
}

fn collect_block_bindings(stmts: &[Stmt], index: &mut CallerIndex) -> Option<ScopeBindings> {
  let has_binding_item = stmts.iter().any(|stmt| {
    matches!(stmt, Stmt::Item(Item::Use(_) | Item::Type(_))) && !has_cfg_test(stmt_attrs(stmt))
  });
  if !has_binding_item {
    return None;
  }
  let mut scope = ScopeBindings { is_module: false, ..ScopeBindings::default() };
  for stmt in stmts {
    if let Stmt::Item(item) = stmt {
      collect_item_binding(item, &mut scope, index);
    }
  }
  Some(scope)
}

fn collect_item_binding(item: &Item, scope: &mut ScopeBindings, index: &mut CallerIndex) {
  match item {
    | Item::Use(ItemUse { attrs, tree, .. }) if !has_cfg_test(attrs) => {
      collect_tree_bindings(tree, None, &mut scope.uses);
    },
    | Item::Type(ItemType { attrs, ident, ty, .. }) if !has_cfg_test(attrs) => {
      if let Some(target) = impl_target_ident(ty) {
        let alias = ident.to_string();
        index.record_type_alias(&alias, &target);
        scope.type_aliases.insert(alias, target);
      }
    },
    | _ => {},
  }
}

fn collect_tree_bindings(tree: &UseTree, prev_segment: Option<&str>, uses: &mut HashMap<String, UseBinding>) {
  match tree {
    | UseTree::Path(path) => {
      let seg = path.ident.to_string();
      collect_tree_bindings(&path.tree, Some(&seg), uses);
    },
    | UseTree::Group(group) => {
      for item in &group.items {
        collect_tree_bindings(item, prev_segment, uses);
      }
    },
    | UseTree::Name(name) => {
      let ident = name.ident.to_string();
      if ident != "self"
        && let Some(q) = prev_segment.filter(|seg| is_type_like_ident(seg))
      {
        uses.insert(ident.clone(), UseBinding { qualifier: Some(q.to_string()), name: ident });
      }
    },
    | UseTree::Rename(rename) => {
      let alias = rename.rename.to_string();
      if alias == "_" {
        return;
      }
      let orig = rename.ident.to_string();
      if orig == "self" {
        if let Some(q) = prev_segment {
          uses.insert(alias, UseBinding { qualifier: None, name: q.to_string() });
        }
      } else {
        let qualifier = prev_segment.filter(|seg| is_type_like_ident(seg)).map(str::to_string);
        uses.insert(alias, UseBinding { qualifier, name: orig });
      }
    },
    | UseTree::Glob(_) => {},
  }
}
