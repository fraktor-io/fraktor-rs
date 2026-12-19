// SPDX-License-Identifier: Apache-2.0
//! Finds the measured methods in the syntax tree of a crate's sources.

use std::{
  collections::BTreeMap,
  fs,
  path::{Path, PathBuf},
};

use fsm_timer_scan_domain::Method;
use proc_macro2::{LineColumn, TokenStream, TokenTree};
use syn::{
  spanned::Spanned,
  visit::{self, Visit},
  Expr, ExprMethodCall, ImplItem, ImplItemFn, ItemImpl, Macro, Member, Stmt, Type,
};

/// A coverage position: 1-based line and 1-based byte column, as llvm-cov reports them.
pub type Pos = (u32, u32);

/// An iterator over the timer table and the first callback body after it.
pub struct Iteration {
  pub entry: Pos,
  pub body:  Option<Pos>,
}

/// Where one measured method sits and where it reads the timer table.
pub struct Located {
  pub method:     Method,
  pub file:       PathBuf,
  pub first:      u32,
  pub last:       u32,
  pub entry:      Pos,
  pub lookups:    Vec<Pos>,
  pub iterations: Vec<Iteration>,
  /// Macro invocations whose tokens name the timer table, by macro name and line. `syn` keeps
  /// macro arguments as tokens, so a read inside them would go uncounted.
  pub hidden:     Vec<(String, u32)>,
}

/// Finds each measured method exactly once among the `.rs` files under `root`.
pub fn locate(root: &Path) -> Result<Vec<Located>, String> {
  let mut found: Vec<Located> = vec![];
  for file in rust_files(root)? {
    let text = fs::read_to_string(&file).map_err(|e| format!("{}: {e}", file.display()))?;
    let tree = syn::parse_file(&text).map_err(|e| format!("{}: {e}", file.display()))?;
    let mut finder = Finder { lines: text.lines().collect(), file: &file, found: &mut found };
    finder.visit_file(&tree);
  }
  if let Some((located, (name, line))) =
    found.iter().find_map(|located| located.hidden.first().map(|hidden| (located, hidden)))
  {
    return Err(format!(
      "{}::{} names fsm_timers inside {name}! at {}:{line}, where its rows cannot be counted; read the table \
       outside the macro",
      located.method.owner(),
      located.method.name(),
      located.file.display()
    ));
  }
  for method in Method::ALL {
    let count = found.iter().filter(|located| located.method == method).count();
    if count != 1 {
      return Err(format!(
        "{}::{} is defined {count} times under {}, expected once",
        method.owner(),
        method.name(),
        root.display()
      ));
    }
  }
  found.sort_by_key(|located| Method::ALL.iter().position(|method| *method == located.method));
  Ok(found)
}

fn rust_files(root: &Path) -> Result<Vec<PathBuf>, String> {
  let mut files = vec![];
  let mut dirs = vec![root.to_path_buf()];
  while let Some(dir) = dirs.pop() {
    for entry in fs::read_dir(&dir).map_err(|e| format!("{}: {e}", dir.display()))? {
      let path = entry.map_err(|e| format!("{}: {e}", dir.display()))?.path();
      if path.is_dir() {
        dirs.push(path);
      } else if path.extension().is_some_and(|ext| ext == "rs") {
        files.push(path.canonicalize().map_err(|e| format!("{}: {e}", path.display()))?);
      }
    }
  }
  files.sort();
  Ok(files)
}

struct Finder<'a> {
  lines: Vec<&'a str>,
  file:  &'a Path,
  found: &'a mut Vec<Located>,
}

impl Finder<'_> {
  fn pos(&self, at: LineColumn) -> Pos {
    let text = self.lines.get(at.line - 1).copied().unwrap_or_default();
    let byte = text.char_indices().nth(at.column).map_or(text.len(), |(index, _)| index);
    (u32::try_from(at.line).unwrap_or(u32::MAX), u32::try_from(byte + 1).unwrap_or(u32::MAX))
  }

  fn located(&self, method: Method, item: &ImplItemFn) -> Located {
    let entry =
      item.block.stmts.first().map_or(item.block.brace_token.span.close().start(), |stmt| stmt.span().start());
    let mut reads = Reads { finder: self, lookups: vec![], iterations: BTreeMap::new(), hidden: vec![] };
    reads.visit_block(&item.block);
    let (lookups, iterations, hidden) = (reads.lookups, reads.iterations, reads.hidden);
    Located {
      method,
      file: self.file.to_path_buf(),
      first: self.pos(item.sig.fn_token.span.start()).0,
      last: self.pos(item.block.brace_token.span.close().start()).0,
      entry: self.pos(entry),
      lookups,
      iterations: iterations.into_iter().map(|(entry, body)| Iteration { entry, body }).collect(),
      hidden,
    }
  }
}

impl<'ast> Visit<'ast> for Finder<'_> {
  fn visit_item_impl(&mut self, item: &'ast ItemImpl) {
    let owner = match &*item.self_ty {
      | Type::Path(path) => path.path.segments.last().map(|segment| segment.ident.to_string()),
      | _ => None,
    };
    for member in &item.items {
      let ImplItem::Fn(function) = member else { continue };
      let name = function.sig.ident.to_string();
      let measured =
        Method::ALL.into_iter().find(|method| method.name() == name && owner.as_deref() == Some(method.owner()));
      if let Some(method) = measured {
        let located = self.located(method, function);
        self.found.push(located);
      }
    }
    visit::visit_item_impl(self, item);
  }
}

struct Reads<'a, 'b> {
  finder:     &'b Finder<'a>,
  lookups:    Vec<Pos>,
  iterations: BTreeMap<Pos, Option<Pos>>,
  hidden:     Vec<(String, u32)>,
}

fn names_table(tokens: TokenStream) -> bool {
  tokens.into_iter().any(|token| match token {
    | TokenTree::Ident(ident) => ident == "fsm_timers",
    | TokenTree::Group(group) => names_table(group.stream()),
    | _ => false,
  })
}

fn reads_table(call: &ExprMethodCall, methods: &[&str]) -> bool {
  let Expr::Field(field) = &*call.receiver else { return false };
  matches!(&field.member, Member::Named(name) if name == "fsm_timers")
    && methods.iter().any(|method| call.method == method)
}

fn callback_body(arg: &Expr) -> Option<LineColumn> {
  let Expr::Closure(closure) = arg else { return None };
  Some(match &*closure.body {
    | Expr::Block(block) => {
      block.block.stmts.first().map_or(block.block.brace_token.span.close().start(), |stmt: &Stmt| stmt.span().start())
    },
    | body => body.span().start(),
  })
}

impl<'ast> Visit<'ast> for Reads<'_, '_> {
  fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
    let mut chain = vec![call];
    while let Expr::MethodCall(inner) = &*chain[chain.len() - 1].receiver {
      chain.push(inner);
    }
    for (depth, link) in chain.iter().enumerate() {
      if reads_table(link, &["iter", "range"]) {
        let body = chain[..depth].iter().rev().find_map(|outer| outer.args.iter().find_map(callback_body));
        let slot = self.iterations.entry(self.finder.pos(link.method.span().start())).or_insert(None);
        if slot.is_none() {
          *slot = body.map(|at| self.finder.pos(at));
        }
      }
    }
    if reads_table(call, &["get"]) {
      self.lookups.push(self.finder.pos(call.method.span().start()));
    }
    visit::visit_expr_method_call(self, call);
  }

  fn visit_macro(&mut self, mac: &'ast Macro) {
    if names_table(mac.tokens.clone()) {
      let name = mac.path.segments.last().map_or_else(String::new, |segment| segment.ident.to_string());
      self.hidden.push((name, self.finder.pos(mac.path.span().start()).0));
    }
  }
}
