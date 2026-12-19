// SPDX-License-Identifier: Apache-2.0
//! The statements of a block whose effect on the block's names the imported route reads (#1435).
use syn::{Fields, Item, Stmt, UseTree};
use trace_read_domain::builtin_macro;

use super::{crate_macros::Replaced, Macros};

/// Macros that expand to an expression or a statement without bringing a name into the block.
pub(super) const EXPRESSION_MACROS: [&str; 20] = [
  "assert",
  "assert_eq",
  "assert_ne",
  "debug_assert",
  "debug_assert_eq",
  "debug_assert_ne",
  "print",
  "println",
  "eprint",
  "eprintln",
  "write",
  "writeln",
  "format",
  "panic",
  "unreachable",
  "todo",
  "unimplemented",
  "dbg",
  "vec",
  "matches",
];

/// The statements whose effect on the block's names the scan reads: `let` and expression
/// statements; `fn`, `const`, `static`, `use`, `enum`, `union`, `trait`, `type`, `impl` and `mod`
/// items; a struct with named fields; a named `macro_rules!` definition; and a call of a built-in
/// expression macro that neither the file nor its crate replaces. Any other statement, such as a
/// unit or tuple struct whose name is also a value, a call of another macro that may expand to a
/// `use`, an `extern crate` or a foreign block, may bring a name into the block.
pub(super) fn readable(stmt: &Stmt, macros: &Macros, replaced: &Replaced) -> bool {
  match stmt {
    | Stmt::Local(_) | Stmt::Expr(..) => true,
    | Stmt::Macro(m) => m.mac.path.segments.last().is_some_and(|s| {
      let name = s.ident.to_string();
      // The crate is read last, and only for a built-in name the file binds as built-in.
      EXPRESSION_MACROS.contains(&name.as_str())
        && builtin_macro(macros.binding(&m.mac.path))
        && !replaced.contains(&name)
    }),
    | Stmt::Item(item) => match item {
      | Item::Fn(_)
      | Item::Const(_)
      | Item::Static(_)
      | Item::Use(_)
      | Item::Enum(_)
      | Item::Union(_)
      | Item::Trait(_)
      | Item::Type(_)
      | Item::Impl(_)
      | Item::Mod(_) => true,
      | Item::Struct(s) => matches!(s.fields, Fields::Named(_)),
      | Item::Macro(m) => m.ident.is_some() && m.mac.path.is_ident("macro_rules"),
      | _ => false,
    },
  }
}

pub(super) fn has_glob(tree: &UseTree) -> bool {
  match tree {
    | UseTree::Path(path) => has_glob(&path.tree),
    | UseTree::Group(group) => group.items.iter().any(has_glob),
    | UseTree::Glob(_) => true,
    | UseTree::Name(_) | UseTree::Rename(_) => false,
  }
}
