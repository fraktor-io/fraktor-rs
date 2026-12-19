// SPDX-License-Identifier: Apache-2.0
//! Follow a path through `use` items, aliases, globs and `self`, `super` and `crate` to the module
//! files of the crate. A runner name is credited only when every step resolves and the path ends
//! in another crate or in a function of this crate that reaches one; any step that does not
//! resolve is rejected (#1825).
use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fs,
  path::{Path, PathBuf},
  rc::Rc,
};

use syn::{
  punctuated::Punctuated,
  visit::{self, Visit},
  Block, Expr, ExprCall, ForeignItem, Item, ItemFn, ItemMod, Lit, Macro, Meta, Stmt, Token, UseTree,
};
use trace_read_domain::{block_halts, branch_runs, statement_runs};

use super::{key, path_names, reach, Bound, Macros, RUNNERS};

/// Steps a path may take through imports and globs before it counts as unresolved.
const DEPTH: usize = 32;

/// A module: the file that holds it, the inline `mod` names inside that file, and the directory
/// its out-of-line `mod` children live in, unknown when the file is not found under a crate root.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Module {
  file:   PathBuf,
  inline: Vec<String>,
  dir:    Option<PathBuf>,
}

impl Module {
  pub(super) fn child(&self, name: String) -> Module {
    let mut inline = self.inline.clone();
    inline.push(name);
    Module { file: self.file.clone(), inline, dir: self.dir.clone() }
  }
}

/// What a path names once every step resolves.
pub(super) enum Target {
  /// An item of another crate, by its name there: the path's first name is not an item or import
  /// of the module.
  Extern(String),
  Module(Module),
  /// A function of this crate, by the module that defines it and its name.
  Fn(Module, String),
  /// A type, constant, static, associated item or anything else that is not a function.
  Other,
}

/// What a name is in one module.
pub(super) enum Lookup {
  Found(Target),
  /// Neither an item nor an import of the module, nor of a module it globs.
  Missing,
  /// A step does not resolve: a missing module file, a duplicate, a glob of something other than a
  /// module, or an item macro that may define the name.
  Unknown,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Namespace {
  Type,
  Value,
}

/// The modules of one crate: its root and, for each out-of-line module file, the module it holds
/// and the module that declares it. A file declared twice maps to `None`.
struct Tree {
  root:  Module,
  files: BTreeMap<PathBuf, Option<(Module, Module)>>,
}

/// Parsed files and crate trees, shared by every registration of one run.
#[derive(Default)]
pub(super) struct Crates {
  files: RefCell<BTreeMap<PathBuf, Option<Rc<syn::File>>>>,
  trees: RefCell<BTreeMap<PathBuf, Rc<Tree>>>,
}

fn path_attr(item: &ItemMod) -> Result<Option<String>, ()> {
  let mut found = None;
  for attr in &item.attrs {
    if attr.path().is_ident("cfg_attr") {
      return Err(());
    }
    if !attr.path().is_ident("path") {
      continue;
    }
    let Meta::NameValue(value) = &attr.meta else { return Err(()) };
    let Expr::Lit(lit) = &value.value else { return Err(()) };
    let Lit::Str(path) = &lit.lit else { return Err(()) };
    if found.replace(path.value()).is_some() {
      return Err(());
    }
  }
  Ok(found)
}

/// The file an out-of-line `mod` declared in `at` loads: `#[path]` relative to the declaring file,
/// or `name.rs` or `name/mod.rs` under the module's directory, but never both.
fn mod_file(at: &Module, item: &ItemMod) -> Option<Module> {
  let dir = at.dir.as_ref()?;
  let (file, dir) = match path_attr(item).ok()? {
    | Some(path) if at.inline.is_empty() => {
      let file = at.file.parent()?.join(path);
      let dir = file.parent()?.to_owned();
      (file, dir)
    },
    | Some(_) => return None,
    | None => {
      let base = at.inline.iter().fold(dir.clone(), |dir, name| dir.join(name));
      let name = key(&item.ident);
      let flat = base.join(format!("{name}.rs"));
      let nested = base.join(&name).join("mod.rs");
      match (flat.is_file(), nested.is_file()) {
        | (true, false) => (flat, base.join(name)),
        | (false, true) => (nested, base.join(name)),
        | _ => return None,
      }
    },
  };
  Some(Module { file: file.canonicalize().ok()?, inline: Vec::new(), dir: Some(dir) })
}

fn compiled(items: &[Item]) -> impl Iterator<Item = &Item> {
  items.iter().filter(|item| reach::compiled(reach::item_attrs(item)))
}

/// The crate roots a file under `package` can belong to, by the directory it is in.
fn roots(package: &Path, source: &Path) -> Vec<PathBuf> {
  let Ok(relative) = source.strip_prefix(package) else { return Vec::new() };
  let parts: Vec<_> = relative.iter().filter_map(|part| part.to_str()).collect();
  let entries = |dir: PathBuf| -> Vec<PathBuf> {
    let Ok(read) = fs::read_dir(&dir) else { return Vec::new() };
    let mut found: Vec<PathBuf> = read
      .filter_map(|entry| entry.ok().map(|entry| entry.path()))
      .map(|path| if path.is_dir() { path.join("main.rs") } else { path })
      .filter(|path| path.extension().is_some_and(|ext| ext == "rs"))
      .collect();
    found.sort();
    found
  };
  match parts.as_slice() {
    | ["src", "bin", ..] => entries(package.join("src/bin")),
    | ["src", ..] => vec![package.join("src/lib.rs"), package.join("src/main.rs")],
    | [dir @ ("tests" | "examples" | "benches"), ..] => entries(package.join(dir)),
    | _ => Vec::new(),
  }
}

impl Crates {
  fn parse(&self, file: &Path) -> Option<Rc<syn::File>> {
    if let Some(parsed) = self.files.borrow().get(file) {
      return parsed.clone();
    }
    let parsed = fs::read_to_string(file).ok().and_then(|code| syn::parse_file(&code).ok()).map(Rc::new);
    self.files.borrow_mut().insert(file.to_owned(), parsed.clone());
    parsed
  }

  fn tree(&self, root: &Path) -> Rc<Tree> {
    if let Some(tree) = self.trees.borrow().get(root) {
      return Rc::clone(tree);
    }
    let tree = Rc::new(self.crawl(root));
    self.trees.borrow_mut().insert(root.to_owned(), Rc::clone(&tree));
    tree
  }

  fn crawl(&self, root: &Path) -> Tree {
    let top = Module { file: root.to_owned(), inline: Vec::new(), dir: root.parent().map(Path::to_path_buf) };
    let mut files = BTreeMap::new();
    let mut pending = vec![top.clone()];
    while let Some(module) = pending.pop() {
      let Some(parsed) = self.parse(&module.file) else { continue };
      let mut stack = vec![(module, parsed.items.as_slice())];
      while let Some((at, items)) = stack.pop() {
        for item in compiled(items) {
          let Item::Mod(declared) = item else { continue };
          if let Some((_, inner)) = &declared.content {
            stack.push((at.child(key(&declared.ident)), inner));
          } else if let Some(child) = mod_file(&at, declared) {
            if child.file == root || files.contains_key(&child.file) {
              files.insert(child.file.clone(), None);
            } else {
              files.insert(child.file.clone(), Some((child.clone(), at.clone())));
              pending.push(child);
            }
          }
        }
      }
    }
    Tree { root: top, files }
  }

  /// The resolver for a test file and the module it holds, found by walking down from the one crate
  /// root that declares it. Outside any crate the file's out-of-line children and `crate::` and
  /// `super::` from its top never resolve.
  pub(super) fn resolver(&self, source: &Path) -> (Resolver<'_>, Module) {
    let outside = Module { file: source.to_owned(), inline: Vec::new(), dir: None };
    let Some(package) = source.ancestors().skip(1).find(|dir| dir.join("Cargo.toml").is_file()) else {
      return (Resolver { crates: self, tree: None, active: RefCell::default() }, outside);
    };
    let mut found = Vec::new();
    for root in roots(package, source).into_iter().filter(|root| root.is_file()) {
      let Ok(root) = root.canonicalize() else { continue };
      let tree = self.tree(&root);
      if root == source {
        found.push((Rc::clone(&tree), tree.root.clone()));
      } else if let Some(entry) = tree.files.get(source) {
        found.push((Rc::clone(&tree), entry.as_ref().map_or_else(|| outside.clone(), |(module, _)| module.clone())));
      }
    }
    match found.len() {
      | 1 => {
        let (tree, module) = found.remove(0);
        (Resolver { crates: self, tree: Some(tree), active: RefCell::default() }, module)
      },
      | _ => (Resolver { crates: self, tree: None, active: RefCell::default() }, outside),
    }
  }
}

/// Resolves paths within the crate of one test file.
pub(super) struct Resolver<'c> {
  crates: &'c Crates,
  tree:   Option<Rc<Tree>>,
  /// The globs whose paths are being resolved, which bring nothing to their own path.
  active: RefCell<BTreeSet<(Module, Vec<String>)>>,
}

/// The names one module gives `name`, and the globs it may also come from.
#[derive(Default)]
struct Names {
  hits:   Vec<Hit>,
  globs:  Vec<(bool, Vec<String>)>,
  opaque: bool,
}

enum Hit {
  Target(Target),
  Unknown,
  Import(bool, Vec<String>),
}

impl Names {
  fn of(at: &Module, items: &[Item], name: &str, ns: Namespace) -> Self {
    let mut names = Names::default();
    for item in compiled(items) {
      let hit = match item {
        | Item::Mod(m) if ns == Namespace::Type && key(&m.ident) == name => Some(match &m.content {
          | Some(_) => Hit::Target(Target::Module(at.child(name.to_owned()))),
          | None => mod_file(at, m).map_or(Hit::Unknown, |module| Hit::Target(Target::Module(module))),
        }),
        | Item::Fn(f) if ns == Namespace::Value && key(&f.sig.ident) == name => {
          Some(Hit::Target(Target::Fn(at.clone(), name.to_owned())))
        },
        | Item::Const(c) if ns == Namespace::Value && key(&c.ident) == name => Some(Hit::Target(Target::Other)),
        | Item::Static(s) if ns == Namespace::Value && key(&s.ident) == name => Some(Hit::Target(Target::Other)),
        | Item::Struct(s) if key(&s.ident) == name => Some(Hit::Target(Target::Other)),
        | Item::ExternCrate(e) if key(e.rename.as_ref().map_or(&e.ident, |(_, id)| id)) == name => {
          // `extern crate self as name;` names this crate, not another one.
          Some(if e.ident == "self" { Hit::Unknown } else { Hit::Target(Target::Extern(key(&e.ident))) })
        },
        | Item::Use(u) => {
          names.imports(&u.tree, &mut Vec::new(), u.leading_colon.is_some(), name);
          None
        },
        | Item::Macro(m) => {
          names.opaque |= m.ident.is_none();
          None
        },
        | Item::Verbatim(_) => {
          names.opaque = true;
          None
        },
        | Item::ForeignMod(foreign) => foreign
          .items
          .iter()
          .any(|item| match item {
            | ForeignItem::Fn(f) => key(&f.sig.ident) == name,
            | ForeignItem::Static(s) => key(&s.ident) == name,
            | ForeignItem::Type(t) => key(&t.ident) == name,
            | _ => true,
          })
          .then_some(Hit::Target(Target::Other)),
        | other if ns == Namespace::Type && super::defined_item(other).is_some_and(|n| n == name) => {
          Some(Hit::Target(Target::Other))
        },
        | _ => None,
      };
      names.hits.extend(hit);
    }
    names
  }

  fn imports(&mut self, tree: &UseTree, prefix: &mut Vec<String>, leading: bool, name: &str) {
    let import = |prefix: &[String], ident: &syn::Ident| {
      let mut path = prefix.to_vec();
      if ident != "self" {
        path.push(key(ident));
      }
      Hit::Import(leading, path)
    };
    match tree {
      | UseTree::Path(path) => {
        prefix.push(key(&path.ident));
        self.imports(&path.tree, prefix, leading, name);
        prefix.pop();
      },
      | UseTree::Name(n) => {
        let bound = if n.ident == "self" { prefix.last().cloned() } else { Some(key(&n.ident)) };
        if bound.as_deref() == Some(name) {
          self.hits.push(import(prefix, &n.ident));
        }
      },
      | UseTree::Rename(r) => {
        if key(&r.rename) == name {
          self.hits.push(import(prefix, &r.ident));
        }
      },
      | UseTree::Glob(_) => self.globs.push((leading, prefix.clone())),
      | UseTree::Group(group) => group.items.iter().for_each(|item| self.imports(item, prefix, leading, name)),
    }
  }
}

impl Resolver<'_> {
  fn items<R>(&self, module: &Module, read: impl FnOnce(&[Item]) -> R) -> Option<R> {
    let parsed = self.crates.parse(&module.file)?;
    let mut items = parsed.items.as_slice();
    for name in &module.inline {
      let mut found = compiled(items).filter_map(|item| match item {
        | Item::Mod(m) if key(&m.ident) == *name => m.content.as_ref().map(|(_, inner)| inner.as_slice()),
        | _ => None,
      });
      items = found.next()?;
      if found.next().is_some() {
        return None;
      }
    }
    Some(read(items))
  }

  fn parent(&self, module: &Module) -> Option<Module> {
    if let Some((_, outer)) = module.inline.split_last() {
      return Some(Module { file: module.file.clone(), inline: outer.to_vec(), dir: module.dir.clone() });
    }
    let tree = self.tree.as_ref()?;
    tree.files.get(&module.file)?.as_ref().map(|(_, parent)| parent.clone())
  }

  fn lookup_in(&self, module: &Module, name: &str, ns: Namespace, depth: usize) -> Lookup {
    if depth > DEPTH {
      return Lookup::Unknown;
    }
    let Some(names) = self.items(module, |items| Names::of(module, items, name, ns)) else { return Lookup::Unknown };
    let mut hits = names.hits.into_iter();
    match (hits.next(), hits.next()) {
      | (Some(_), Some(_)) | (Some(Hit::Unknown), None) => return Lookup::Unknown,
      | (Some(Hit::Target(target)), None) => return Lookup::Found(target),
      | (Some(Hit::Import(leading, path)), None) => {
        return self.resolve_at(module, &path, leading, ns, depth + 1).map_or(Lookup::Unknown, Lookup::Found);
      },
      | (None, _) => {},
    }
    let mut found = None;
    for (leading, prefix) in &names.globs {
      let glob = (module.clone(), prefix.clone());
      if !self.active.borrow_mut().insert(glob.clone()) {
        continue;
      }
      let globbed = self.resolve_at(module, prefix, *leading, Namespace::Type, depth + 1);
      self.active.borrow_mut().remove(&glob);
      match globbed {
        | Some(Target::Extern(_)) => {},
        | Some(Target::Module(globbed)) => match self.lookup_in(&globbed, name, ns, depth + 1) {
          | Lookup::Found(target) if found.is_none() => found = Some(target),
          | Lookup::Missing => {},
          | _ => return Lookup::Unknown,
        },
        | _ => return Lookup::Unknown,
      }
    }
    match found {
      | Some(target) => Lookup::Found(target),
      | None if names.opaque => Lookup::Unknown,
      | None => Lookup::Missing,
    }
  }

  /// What `name` is in `module` as a function or value: an item, an import, or a name a glob
  /// brings.
  pub(super) fn lookup(&self, module: &Module, name: &str) -> Lookup {
    self.lookup_in(module, name, Namespace::Value, 0)
  }

  fn resolve_at(&self, from: &Module, path: &[String], leading: bool, ns: Namespace, depth: usize) -> Option<Target> {
    let (first, rest) = path.split_first()?;
    let outside = || Some(Target::Extern(path.last().cloned().unwrap_or_default()));
    if leading {
      return outside();
    }
    let first_ns = if rest.is_empty() { ns } else { Namespace::Type };
    let mut at = match first.as_str() {
      | "crate" => Target::Module(self.tree.as_ref()?.root.clone()),
      | "self" => Target::Module(from.clone()),
      | "super" => Target::Module(self.parent(from)?),
      | _ => match self.lookup_in(from, first, first_ns, depth) {
        | Lookup::Found(target) => target,
        | Lookup::Missing => Target::Extern(first.clone()),
        | Lookup::Unknown => return None,
      },
    };
    for (i, name) in rest.iter().enumerate() {
      let step_ns = if i + 1 == rest.len() { ns } else { Namespace::Type };
      at = match at {
        | Target::Extern(_) => return outside(),
        | Target::Module(module) => match name.as_str() {
          | "self" => Target::Module(module),
          | "super" => Target::Module(self.parent(&module)?),
          | _ => match self.lookup_in(&module, name, step_ns, depth) {
            | Lookup::Found(target) => target,
            | Lookup::Missing | Lookup::Unknown => return None,
          },
        },
        | Target::Fn(..) | Target::Other => return Some(Target::Other),
      };
    }
    Some(at)
  }

  /// Where a path written in `from` leads, or `None` when a step does not resolve.
  pub(super) fn resolve(&self, from: &Module, path: &syn::Path) -> Option<Target> {
    self.resolve_at(from, &path_names(path), path.leading_colon.is_some(), Namespace::Value, 0)
  }

  /// Where the glob imports `globs`, written in `from`, take `name`: `None` when none of them
  /// brings it, and a rejection when one does not resolve or starts at a name `local` binds.
  pub(super) fn through_globs(
    &self,
    from: &Module,
    globs: &[(bool, Vec<String>)],
    name: &str,
    local: impl Fn(&str) -> bool,
  ) -> Option<bool> {
    let mut found = None;
    for (leading, prefix) in globs {
      if !leading && prefix.first().is_some_and(|first| local(first)) {
        return Some(false);
      }
      match self.resolve_at(from, prefix, *leading, Namespace::Type, 0) {
        | Some(Target::Extern(_)) => {},
        | Some(Target::Module(module)) => match self.lookup(&module, name) {
          | Lookup::Found(target) if found.is_none() => found = Some(self.reads(&target, name)),
          | Lookup::Missing => {},
          | _ => return Some(false),
        },
        | _ => return Some(false),
      }
    }
    found
  }

  /// What a call under the runner name `called` reaches reads a trace when it is the item of that
  /// name in another crate, or a function of this crate that reaches a runner. Under
  /// `named_mbt_config` it is a function that only builds a config from its first argument.
  pub(super) fn reads(&self, target: &Target, called: &str) -> bool {
    match target {
      | Target::Extern(item) => item == called,
      | Target::Fn(module, name) if called == "named_mbt_config" => {
        self.function(module, name).is_some_and(|f| super::runner::builds_config(&f))
      },
      | Target::Fn(module, name) => self.reaches(module, name, &mut BTreeSet::new()),
      | Target::Module(_) | Target::Other => false,
    }
  }

  /// The one compiled function `module` defines under `name`.
  fn function(&self, module: &Module, name: &str) -> Option<ItemFn> {
    self.items(module, |items| {
      let mut found = compiled(items).filter_map(|item| match item {
        | Item::Fn(f) if key(&f.sig.ident) == name => Some(f.clone()),
        | _ => None,
      });
      let first = found.next();
      first.filter(|_| found.next().is_none())
    })?
  }

  /// A function of the crate reaches a runner when a call it can run resolves to a runner name in
  /// another crate, or to a function of the crate that reaches one.
  fn reaches(&self, module: &Module, name: &str, seen: &mut BTreeSet<(Module, String)>) -> bool {
    if !seen.insert((module.clone(), name.to_owned())) {
      return false;
    }
    let Some(function) = self.function(module, name) else { return false };
    let mut bound = Bound::default();
    bound.visit_item_fn(&function);
    let mut walk = Reach { resolver: self, module, bound: &bound, seen, found: false };
    walk.visit_block(&function.block);
    walk.found
  }
}

/// Walks the calls a function of the crate can run, skipping dead branches and nested items.
struct Reach<'r, 'c> {
  resolver: &'r Resolver<'c>,
  module:   &'r Module,
  bound:    &'r Bound,
  seen:     &'r mut BTreeSet<(Module, String)>,
  found:    bool,
}

impl Reach<'_, '_> {
  fn passed(&mut self, args: &Punctuated<Expr, Token![,]>) {
    for arg in args {
      if let Expr::Closure(closure) = super::unparen(arg) {
        self.visit_expr(&closure.body);
      }
    }
  }

  fn call(&mut self, path: &syn::ExprPath) -> bool {
    if path.qself.is_some() {
      return false;
    }
    let names = path_names(&path.path);
    let Some(last) = names.last() else { return false };
    if path.path.leading_colon.is_none() && names.first().is_some_and(|first| self.bound.0.contains(first)) {
      return false;
    }
    let target = if names.len() == 1 && !self.bound.1.is_empty() {
      match self.resolver.through_globs(self.module, &self.bound.1, last, |n| self.bound.0.contains(n)) {
        | Some(verdict) => return verdict,
        | None => self.resolver.resolve(self.module, &path.path),
      }
    } else {
      self.resolver.resolve(self.module, &path.path)
    };
    match target {
      | Some(Target::Extern(item)) => RUNNERS.contains(&item.as_str()),
      | Some(Target::Fn(module, name)) => self.resolver.reaches(&module, &name, self.seen),
      | _ => false,
    }
  }
}

impl<'ast> Visit<'ast> for Reach<'_, '_> {
  fn visit_block(&mut self, block: &'ast Block) {
    let macros = Macros::default();
    let mut diverged = false;
    for stmt in &block.stmts {
      let cfg = reach::statement_cfg(stmt);
      if !statement_runs(cfg, diverged) {
        continue;
      }
      self.visit_stmt(stmt);
      diverged |= block_halts(cfg, reach::diverges(stmt, &macros));
    }
  }

  fn visit_stmt(&mut self, stmt: &'ast Stmt) {
    if !matches!(stmt, Stmt::Item(_)) {
      visit::visit_stmt(self, stmt);
    }
  }

  fn visit_expr_if(&mut self, expr: &'ast syn::ExprIf) {
    let condition = reach::condition(&expr.cond, &Macros::default());
    self.visit_expr(&expr.cond);
    if branch_runs(condition, true) {
      self.visit_block(&expr.then_branch);
    }
    if let Some((_, branch)) = expr.else_branch.as_ref().filter(|_| branch_runs(condition, false)) {
      self.visit_expr(branch);
    }
  }

  fn visit_expr_while(&mut self, expr: &'ast syn::ExprWhile) {
    self.visit_expr(&expr.cond);
    if branch_runs(reach::condition(&expr.cond, &Macros::default()), true) {
      self.visit_block(&expr.body);
    }
  }

  fn visit_item(&mut self, _: &'ast Item) {}

  fn visit_expr_call(&mut self, call: &'ast ExprCall) {
    if !self.found {
      if let Expr::Path(path) = call.func.as_ref() {
        self.found = self.call(path);
      }
    }
    visit::visit_expr_call(self, call);
    self.passed(&call.args);
  }

  fn visit_expr_method_call(&mut self, call: &'ast syn::ExprMethodCall) {
    visit::visit_expr_method_call(self, call);
    self.passed(&call.args);
  }

  /// A closure runs only when it is passed to a call, never when it is bound or dropped.
  fn visit_expr_closure(&mut self, _: &'ast syn::ExprClosure) {}

  fn visit_macro(&mut self, mac: &'ast Macro) {
    if let Ok(args) = mac.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) {
      args.iter().for_each(|arg| self.visit_expr(arg));
    }
  }
}
