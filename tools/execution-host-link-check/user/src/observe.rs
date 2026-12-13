// SPDX-License-Identifier: Apache-2.0

//! What a system on the host does, printed as `label.key=value` lines for
//! check.py: whether its permit catches a panic, whether a call back into it
//! from the context that holds the permit reuses it, and how it names the
//! execution contexts of two threads.

use std::panic::{catch_unwind, set_hook, AssertUnwindSafe};

use fraktor_actor_kernel::{ActorSystem, PermitOutcome, ShardBoundary};

/// A boundary of its own that does not wrap the standard one, and names no
/// execution context.
use std::thread;
pub struct OwnBoundary;

impl ShardBoundary for OwnBoundary {}

pub fn observe(label: &str, system: &ActorSystem) {
  set_hook(Box::new(|_| {}));
  let caught = match catch_unwind(AssertUnwindSafe(|| system.with_permit(|_| panic!("work panicked")))) {
    | Ok(PermitOutcome::Caught) => "true",
    | Err(_) => "false",
    | Ok(other) => panic!("a panicking work gave {other:?}"),
  };
  println!("{label}.caught_panic={caught}");

  let mut inner = None;
  let outer = system.with_permit(|system| inner = Some(system.with_permit(|_| {})));
  assert_eq!(outer, PermitOutcome::Ran, "{label}: the outer work takes the permit");
  println!("{label}.reentry={:?}", inner.expect("the outer work ran"));

  let here = system.execution_context();
  let there = thread::scope(|scope| scope.spawn(|| system.execution_context()).join().expect("joined"));
  let contexts = match (here, there) {
    | (None, None) => "unnamed",
    | (Some(a), Some(b)) if a != b => "distinct",
    | (Some(_), Some(_)) => "same",
    | _ => "mixed",
  };
  println!("{label}.contexts={contexts}");
}
