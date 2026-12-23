// SPDX-License-Identifier: Apache-2.0
//! `hand-over-order`: the lock-free hand-overs of a waiting run and of the end stay sequentially consistent.
//! The reasons are in `notes/hand-over-order.md`.
use std::path::Path;

use syn::{
  ImplItemFn, PathSegment,
  visit::{self, Visit},
};

use crate::{ast, check_context::CheckContext, position::Position, rule::Rule, sink::Sink, source_file::SourceFile};

/// The crate root whose check reports a guarded file that is gone.
const CRATE_ROOT: &str = "crates/actor/kernel/src/lib.rs";

/// The files that hold the two sides of a hand-over.
const GUARDED: [Guarded; 4] = [
  Guarded { path: "crates/actor/kernel/src/kernel/dispatch/mailbox/waiting_run.rs", functions: None },
  Guarded {
    path: "crates/actor/kernel/src/kernel/dispatch/mailbox/status.rs",
    functions: Some(&["is_closed_seq_cst", "become_closed"]),
  },
  Guarded {
    path: "crates/actor/kernel/src/kernel/executor/settle_attention.rs",
    functions: Some(&["raise_end", "is_end_raised"]),
  },
  Guarded {
    path: "crates/actor/kernel/src/kernel/dispatch/mailbox/reservation_tracker.rs",
    functions: Some(&["release", "live"]),
  },
];

/// A file of the kernel and what of it must use `SeqCst` only.
struct Guarded {
  path: &'static str,
  /// The functions the rule covers, or `None` for the whole file.
  functions: Option<&'static [&'static str]>,
}

pub(crate) struct HandOverOrder;

impl Rule for HandOverOrder {
  fn id(&self) -> &'static str {
    "hand-over-order"
  }

  fn help(&self) -> &'static str {
    "Use `Ordering::SeqCst` for every atomic access of the hand-over: a sender leaves its run and then reads the closed flag and the end, while a close and the end write first and then take the run. Whoever has done its work leaves the count of live work and then reads the end, while whoever asks for the end writes first and then reads the count. A guarded file or function that moves takes its entry in `GUARDED` (tools/syn-check/src/rules/hand_over_order.rs) with it."
  }

  fn check(&self, file: &SourceFile, cx: &CheckContext<'_>, sink: &mut Sink) {
    let path = file.normalized_path();
    if let Some(root) = path.strip_suffix(CRATE_ROOT) {
      for guarded in &GUARDED {
        if cx.workspace.source(&Path::new(root).join(guarded.path)).is_none() {
          sink.report(Position::START, format!("`{}` is gone, so nothing checks the hand-over there", guarded.path));
        }
      }
      return;
    }
    let guarded = GUARDED.iter().find(|guarded| path.ends_with(guarded.path));
    if let (Some(guarded), Some(ast)) = (guarded, file.ast()) {
      check_file(guarded, ast, sink);
    }
  }
}

fn check_file(guarded: &Guarded, file: &syn::File, sink: &mut Sink) {
  let Some(functions) = guarded.functions else {
    let mut orders = Orders::default();
    orders.visit_file(file);
    orders.report("the waiting run", ast::start(file), sink);
    return;
  };
  let mut found = Functions { names: functions, orders: Vec::new() };
  found.visit_file(file);
  for name in functions {
    match found.orders.iter().find(|(found, _, _)| found == name) {
      | Some((_, at, orders)) => orders.report(&format!("`{name}`"), *at, sink),
      | None => sink.report(ast::start(file), format!("`{name}` is gone, so nothing checks the hand-over there")),
    }
  }
}

/// The orderings a piece of the code names.
#[derive(Default)]
struct Orders {
  seq_cst: bool,
  weaker: Vec<(Position, String)>,
}

impl Orders {
  fn report(&self, what: &str, at: Position, sink: &mut Sink) {
    for (at, order) in &self.weaker {
      sink.report(*at, format!("{what} uses `{order}`; the hand-over needs `SeqCst`"));
    }
    if !self.seq_cst && self.weaker.is_empty() {
      sink.report(at, format!("{what} names no `SeqCst` access; the hand-over needs one"));
    }
  }
}

impl<'ast> Visit<'ast> for Orders {
  fn visit_path_segment(&mut self, segment: &'ast PathSegment) {
    if segment.ident == "SeqCst" {
      self.seq_cst = true;
    } else if ["Relaxed", "Acquire", "Release", "AcqRel"].iter().any(|order| segment.ident == order) {
      self.weaker.push((ast::start(segment), segment.ident.to_string()));
    }
    visit::visit_path_segment(self, segment);
  }
}

/// The orderings of the functions in `names`.
struct Functions {
  names: &'static [&'static str],
  orders: Vec<(&'static str, Position, Orders)>,
}

impl<'ast> Visit<'ast> for Functions {
  fn visit_impl_item_fn(&mut self, function: &'ast ImplItemFn) {
    if let Some(name) = self.names.iter().find(|name| function.sig.ident == **name) {
      let mut orders = Orders::default();
      orders.visit_block(&function.block);
      self.orders.push((name, ast::start(&function.sig), orders));
    }
  }
}
