// SPDX-License-Identifier: Apache-2.0
//! Path, import, glob, and wrapper-binding classification for `trace-read` (#1825).
use std::collections::BTreeSet;

use syn::{
  visit::{self, Visit},
  Expr, Item, Pat, UseTree,
};
use trace_read_domain::{classify_path_head, PathOrigin};

use super::{key, reach};

/// Where a call or `use` path leads from the test's module (#1825).
pub(super) enum PathTarget {
  /// An item of the test's module under this name: a bare name, or one qualified only by `self::`.
  Module(String),
  /// A path the scan does not resolve, which never names a runner: through `super::`, straight
  /// through `crate::` to a name, or through a module or type this file defines.
  Unseen,
  /// A path through another module or crate, such as `support::run_mbt`.
  Foreign,
}

pub(super) struct PathScope<'a> {
  pub(super) defined:          &'a BTreeSet<String>,
  pub(super) crate_defined:    &'a BTreeSet<String>,
  pub(super) glob_defined:     &'a BTreeSet<String>,
  pub(super) imported_modules: &'a BTreeSet<String>,
  pub(super) unseen_glob:      bool,
  pub(super) module_scope:     Option<&'a PathScope<'a>>,
}

/// Classifies a call or `use` path via the Lean-proven `classify_path_head` priority rule (#1825).
pub(super) fn path_target(
  leading_colon: bool,
  names: &[String],
  scope: &PathScope<'_>,
  extra_defined: impl Fn(&str) -> bool,
) -> PathTarget {
  if leading_colon {
    return PathTarget::Foreign;
  }
  let (scope, use_extra) = if matches!(names.first().map(String::as_str), Some("self" | "crate")) {
    match scope.module_scope {
      | Some(mod_scope) => (mod_scope, false),
      | None => (scope, true),
    }
  } else {
    (scope, true)
  };
  let self_prefixed = names.first().is_some_and(|n| n == "self");
  let rest: Vec<&String> = names.iter().skip_while(|n| *n == "self").collect();
  let (crate_prefixed, rest) = match rest.split_first() {
    | Some((first, tail)) if *first == "crate" => (true, tail),
    | _ => (false, &rest[..]),
  };
  match rest {
    | [name] if !crate_prefixed && !matches!(name.as_str(), "self" | "super" | "crate") => {
      PathTarget::Module((*name).clone())
    },
    | [] | [_] => PathTarget::Unseen,
    | [first, ..] => {
      let local_defined = matches!(first.as_str(), "self" | "super" | "crate")
        || scope.defined.contains(first.as_str())
        || (crate_prefixed && scope.crate_defined.contains(first.as_str()))
        || (use_extra && extra_defined(first));
      let explicit_foreign = scope.imported_modules.contains(first.as_str());
      let glob_defined = scope.glob_defined.contains(first.as_str());
      let anchored_opaque_glob = (self_prefixed || crate_prefixed) && scope.unseen_glob;
      match classify_path_head(local_defined, explicit_foreign, glob_defined, anchored_opaque_glob) {
        | PathOrigin::Unseen => PathTarget::Unseen,
        | PathOrigin::Foreign => PathTarget::Foreign,
      }
    },
  }
}

pub(super) fn use_leaf(prefix: &[String], ident: &str) -> Option<(Vec<String>, String)> {
  if ident == "self" {
    let bound = prefix.last()?.clone();
    Some((prefix.to_vec(), bound))
  } else {
    let mut full = prefix.to_vec();
    full.push(ident.to_owned());
    Some((full, ident.to_owned()))
  }
}

pub(super) fn path_names(path: &syn::Path) -> Vec<String> {
  path.segments.iter().map(|s| key(&s.ident)).collect()
}

/// The module or type an item defines, which a path through it never leaves (#1825).
pub(super) fn defined_item(item: &Item) -> Option<String> {
  match item {
    | Item::Mod(m) => Some(key(&m.ident)),
    | Item::Struct(s) => Some(key(&s.ident)),
    | Item::Enum(e) => Some(key(&e.ident)),
    | Item::Union(u) => Some(key(&u.ident)),
    | Item::Trait(t) => Some(key(&t.ident)),
    | Item::Type(t) => Some(key(&t.ident)),
    | _ => None,
  }
}

/// Whether a `use` tree contains any glob (`*`).
pub(super) fn tree_has_glob(tree: &UseTree) -> bool {
  match tree {
    | UseTree::Path(path) => tree_has_glob(&path.tree),
    | UseTree::Group(group) => group.items.iter().any(tree_has_glob),
    | UseTree::Glob(_) => true,
    | UseTree::Name(_) | UseTree::Rename(_) => false,
  }
}

/// Collects every bound name a `use` tree introduces (for non-glob parent `super::*` expansion).
pub(super) fn collect_use_bound_names(tree: &UseTree, prefix: &mut Vec<String>, out: &mut BTreeSet<String>) {
  match tree {
    | UseTree::Path(path) => {
      prefix.push(key(&path.ident));
      collect_use_bound_names(&path.tree, prefix, out);
      prefix.pop();
    },
    | UseTree::Name(name) => {
      if let Some((_, bound)) = use_leaf(prefix, &key(&name.ident)) {
        out.insert(bound);
      }
    },
    | UseTree::Rename(rename) => {
      out.insert(key(&rename.rename));
    },
    | UseTree::Group(group) => {
      for item in &group.items {
        collect_use_bound_names(item, prefix, out);
      }
    },
    | UseTree::Glob(_) => {},
  }
}

/// Resolves a glob prefix (`super`, `crate::...`, `stub::inner`, etc.) to its inline module items,
/// returning `(items, is_bare_super)` (#1825).
pub(super) fn resolve_glob_target<'a>(ctx: &ModuleContext<'a>, prefix: &[String]) -> Option<(&'a [Item], bool)> {
  let mut segs: &[String] = prefix;
  while let Some((first, tail)) = segs.split_first() {
    if first == "self" {
      segs = tail;
    } else {
      break;
    }
  }
  let bare_super = segs.len() == 1 && segs[0] == "super";
  let (mut cur, rest) = match segs.split_first() {
    | Some((first, tail)) if first == "super" => (ctx.parent?, tail),
    | Some((first, tail)) if first == "crate" => (ctx.crate_root, tail),
    | _ => (ctx.items, segs),
  };
  for seg in rest {
    let next = cur.iter().filter(|item| reach::compiled(reach::item_attrs(item))).find_map(|item| match item {
      | Item::Mod(m) if key(&m.ident) == *seg => m.content.as_ref().map(|(_, c)| c.as_slice()),
      | _ => None,
    });
    cur = next?;
  }
  Some((cur, bare_super))
}

/// Whether a glob target is completely known from inline items in this file without needing an
/// opaque `unseen_glob` fallback (#1825).
pub(super) fn glob_is_expandable(ctx: &ModuleContext<'_>, prefix: &[String]) -> bool {
  let Some((items, bare_super)) = resolve_glob_target(ctx, prefix) else {
    return false;
  };
  let mut compiled = items.iter().filter(|item| reach::compiled(reach::item_attrs(item)));
  if bare_super {
    !compiled.any(|item| matches!(item, Item::Use(u) if tree_has_glob(&u.tree)))
  } else {
    !compiled.any(|item| matches!(item, Item::Use(_)))
  }
}

/// Whether a glob imports from a module or path the scan does not resolve (#1825).
pub(super) fn glob_unseen(
  leading: bool,
  prefix: &[String],
  scope: &PathScope<'_>,
  ctx: Option<&ModuleContext<'_>>,
) -> bool {
  if leading {
    return false;
  }
  if ctx.is_some_and(|c| glob_is_expandable(c, prefix)) {
    return false;
  }
  let rest: Vec<&String> = prefix.iter().skip_while(|n| *n == "self").collect();
  if rest.first().is_some_and(|first| matches!(first.as_str(), "self" | "super" | "crate")) {
    return true;
  }
  match path_target(false, prefix, scope, |_| false) {
    | PathTarget::Module(name) => {
      scope.defined.contains(&name) || (scope.glob_defined.contains(&name) && !scope.imported_modules.contains(&name))
    },
    | PathTarget::Unseen => true,
    | PathTarget::Foreign => false,
  }
}

pub(super) struct ModuleContext<'a> {
  pub(super) items:      &'a [Item],
  pub(super) parent:     Option<&'a [Item]>,
  pub(super) crate_root: &'a [Item],
}

/// Collects module/type names defined inside a local inline module or parent module targeted by
/// a glob import (#1825).
pub(super) fn collect_local_glob_names(
  ctx: &ModuleContext<'_>,
  tree: &UseTree,
  leading: bool,
  prefix: &mut Vec<String>,
  glob_defined: &mut BTreeSet<String>,
  glob_values: &mut BTreeSet<String>,
) {
  if leading {
    return;
  }
  match tree {
    | UseTree::Path(path) => {
      prefix.push(key(&path.ident));
      collect_local_glob_names(ctx, &path.tree, leading, prefix, glob_defined, glob_values);
      prefix.pop();
    },
    | UseTree::Group(group) => {
      for item in &group.items {
        collect_local_glob_names(ctx, item, leading, prefix, glob_defined, glob_values);
      }
    },
    | UseTree::Glob(_) => {
      let Some((cur, _)) = resolve_glob_target(ctx, prefix) else {
        return;
      };
      for item in cur.iter().filter(|item| reach::compiled(reach::item_attrs(item))) {
        if let Some(name) = defined_item(item) {
          glob_defined.insert(name);
        }
        match item {
          | Item::Fn(f) => {
            glob_values.insert(key(&f.sig.ident));
          },
          | Item::Const(c) => {
            glob_values.insert(key(&c.ident));
          },
          | Item::Static(s) => {
            glob_values.insert(key(&s.ident));
          },
          | Item::Use(u) => {
            let mut bound = BTreeSet::new();
            collect_use_bound_names(&u.tree, &mut Vec::new(), &mut bound);
            glob_defined.extend(bound.iter().cloned());
            glob_values.extend(bound);
          },
          | _ => {},
        }
      }
    },
    | UseTree::Name(_) | UseTree::Rename(_) => {},
  }
}

/// Adds the names a `use` imports from a path the scan does not resolve, and says whether it globs
/// a module this file defines.
pub(super) fn unseen_imports(
  tree: &UseTree,
  leading: bool,
  scope: &PathScope<'_>,
  ctx: Option<&ModuleContext<'_>>,
  prefix: &mut Vec<String>,
  names: &mut BTreeSet<String>,
) -> bool {
  let is_unseen = |full: &[String]| match path_target(leading, full, scope, |_| false) {
    | PathTarget::Unseen => true,
    | PathTarget::Module(name) => {
      scope.defined.contains(&name)
        || (full.first().is_some_and(|s| s == "self")
          && (scope.unseen_glob || scope.glob_defined.contains(&name))
          && !scope.imported_modules.contains(&name))
    },
    | PathTarget::Foreign => false,
  };
  match tree {
    | UseTree::Path(path) => {
      prefix.push(key(&path.ident));
      let glob = unseen_imports(&path.tree, leading, scope, ctx, prefix, names);
      prefix.pop();
      glob
    },
    | UseTree::Name(name) => {
      if let Some((full, bound)) = use_leaf(prefix, &key(&name.ident)) {
        if is_unseen(&full) {
          names.insert(bound);
        }
      }
      false
    },
    | UseTree::Rename(rename) => {
      if let Some((full, _)) = use_leaf(prefix, &key(&rename.ident)) {
        if is_unseen(&full) {
          names.insert(key(&rename.rename));
        }
      }
      false
    },
    | UseTree::Glob(_) => glob_unseen(leading, prefix, scope, ctx),
    | UseTree::Group(group) => {
      let mut glob = false;
      for item in &group.items {
        glob |= unseen_imports(item, leading, scope, ctx, prefix, names);
      }
      glob
    },
  }
}

pub(super) struct ForeignTargets<'a> {
  pub(super) values:  &'a mut BTreeSet<String>,
  pub(super) modules: &'a mut BTreeSet<String>,
}

pub(super) fn foreign_imports(
  tree: &UseTree,
  leading: bool,
  scope: &PathScope<'_>,
  prefix: &mut Vec<String>,
  out: &mut ForeignTargets<'_>,
) {
  match tree {
    | UseTree::Path(path) => {
      prefix.push(key(&path.ident));
      foreign_imports(&path.tree, leading, scope, prefix, out);
      prefix.pop();
    },
    | UseTree::Name(name) => {
      if let Some((full, bound)) = use_leaf(prefix, &key(&name.ident)) {
        let trusted = leading || full.first().is_some_and(|head| scope.imported_modules.contains(head));
        if (!scope.unseen_glob || trusted)
          && matches!(path_target(leading, &full, scope, |_| false), PathTarget::Foreign)
        {
          out.values.insert(bound.clone());
          out.modules.insert(bound);
        }
      }
    },
    | UseTree::Rename(rename) => {
      if let Some((full, _)) = use_leaf(prefix, &key(&rename.ident)) {
        let trusted = leading || full.first().is_some_and(|head| scope.imported_modules.contains(head));
        if (!scope.unseen_glob || trusted)
          && matches!(path_target(leading, &full, scope, |_| false), PathTarget::Foreign)
        {
          out.modules.insert(key(&rename.rename));
        }
      }
    },
    | UseTree::Group(group) => {
      for item in &group.items {
        foreign_imports(item, leading, scope, prefix, out);
      }
    },
    | UseTree::Glob(_) => {},
  }
}

/// A wrapper's lexical bindings at the statement being checked, the module and type names its
/// body defines, foreign runners its body imports and a local glob that can hide bare names
/// (#1825).
#[derive(Default)]
pub(super) struct Bound {
  pub(super) values:           BTreeSet<String>,
  pub(super) types:            BTreeSet<String>,
  pub(super) imported:         BTreeSet<String>,
  pub(super) imported_modules: BTreeSet<String>,
  pub(super) glob:             bool,
}

impl Bound {
  pub(super) fn add_item(&mut self, item: &Item) {
    match item {
      | Item::Fn(f) => {
        self.values.insert(key(&f.sig.ident));
      },
      | Item::Const(c) => {
        self.values.insert(key(&c.ident));
      },
      | Item::Static(s) => {
        self.values.insert(key(&s.ident));
      },
      | Item::Use(_) => {},
      | other => {
        if let Some(name) = defined_item(other) {
          self.types.insert(name.clone());
          self.values.insert(name);
        }
      },
    }
  }
}

pub(super) fn pattern_names(pat: &Pat, names: &mut BTreeSet<String>) {
  struct Names<'a>(&'a mut BTreeSet<String>);
  impl Visit<'_> for Names<'_> {
    fn visit_pat_ident(&mut self, id: &syn::PatIdent) {
      self.0.insert(key(&id.ident));
      visit::visit_pat_ident(self, id);
    }
  }
  Names(names).visit_pat(pat);
}

pub(super) fn unparen(expr: &Expr) -> &Expr {
  match expr {
    | Expr::Paren(inner) => unparen(&inner.expr),
    | other => other,
  }
}

pub(super) fn renames(tree: &UseTree, names: &mut BTreeSet<String>) {
  match tree {
    | UseTree::Path(path) => renames(&path.tree, names),
    | UseTree::Rename(rename) => {
      names.insert(key(&rename.rename));
    },
    | UseTree::Group(group) => group.items.iter().for_each(|item| renames(item, names)),
    | UseTree::Name(_) | UseTree::Glob(_) => {},
  }
}
