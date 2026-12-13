// SPDX-License-Identifier: Apache-2.0

//! The key at the top of an execution context.

use alloc::collections::BTreeSet;

use crate::{context::host_context, key::Key, unlocked::Unlocked};

/// The contexts that hold a root key now. The lock is held only to add or
/// remove one name, never while a root's section runs, so it has no limit on
/// how many contexts hold a root and no claim waits on another root's end.
static ROOTS: spin::Mutex<BTreeSet<usize>> = spin::Mutex::new(BTreeSet::new());

/// Removes the context from the roots when its section returns or unwinds.
struct RootClaim(Option<usize>);

impl Drop for RootClaim {
  fn drop(&mut self) {
    if let Some(context) = self.0 {
      ROOTS.lock().remove(&context);
    }
  }
}

/// Runs `f` with a key that holds no lock, the start of every chain of
/// [`KeyedCell::with`](crate::KeyedCell::with).
///
/// A context that already holds a root key further out on its call stack
/// may hold keyed locks, so a second root there would hand out a key the
/// types cannot see through. It panics instead. This is where a callback
/// with a fixed signature, such as `Waker::wake` (#1229), lands: it gets no
/// key, and when it runs on a context that holds one it cannot claim another.
///
/// A host that names no context cannot be checked, and every claim succeeds.
pub fn with_root_key<R>(f: impl FnOnce(&mut Key<Unlocked>) -> R) -> R {
  let _claim = claim(host_context());
  f(&mut Key::new())
}

fn claim(context: Option<usize>) -> RootClaim {
  let Some(context) = context else {
    return RootClaim(None);
  };
  if !ROOTS.lock().insert(context) {
    panic!("execution context {context} claimed a root lock key while it already holds one");
  }
  RootClaim(Some(context))
}
