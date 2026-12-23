// SPDX-License-Identifier: Apache-2.0

//! Which execution context holds a lock.

use portable_atomic::{AtomicUsize, Ordering};

use crate::context::NO_CONTEXT;

/// The context that holds a lock, recorded by the holder itself.
///
/// Only a context writes its own name, and it clears the record before it
/// releases the lock, so a context that reads its own name here holds the
/// lock further out on its call stack. Another context may read a stale
/// name or `NO_CONTEXT`, never its own. This is the argument of
/// `GatedExecutor::is_held_by` (#688) and of the `ReentrantMonitor` of #1282,
/// which a `ReentrantCell` has replaced (#2535); the record is the part the two
/// policies share: a detector panics on a match, a reentrant monitor counts a
/// depth.
pub struct OwnerRecord {
  owner: AtomicUsize,
}

/// Keeps a context recorded as the holder, and clears the record when the
/// section that took the lock returns or unwinds.
pub struct OwnerMark<'a> {
  record: &'a OwnerRecord,
  recorded: bool,
}

impl OwnerRecord {
  /// Returns a record that names no holder.
  pub const fn new() -> Self {
    Self { owner: AtomicUsize::new(NO_CONTEXT) }
  }

  /// Returns whether `context` holds the lock further out on its call
  /// stack. No context, `None`, never does.
  pub fn is_held_by(&self, context: Option<usize>) -> bool {
    context.is_some_and(|context| context != NO_CONTEXT && self.owner.load(Ordering::Acquire) == context)
  }

  /// Records `context` as the holder of the lock just taken, until the mark
  /// drops. `None` records nothing.
  pub fn mark(&self, context: Option<usize>) -> OwnerMark<'_> {
    let context = context.filter(|context| *context != NO_CONTEXT);
    if let Some(context) = context {
      self.owner.store(context, Ordering::Release);
    }
    OwnerMark { record: self, recorded: context.is_some() }
  }
}

impl Default for OwnerRecord {
  fn default() -> Self {
    Self::new()
  }
}

impl Drop for OwnerMark<'_> {
  fn drop(&mut self) {
    if self.recorded {
      self.record.owner.store(NO_CONTEXT, Ordering::Release);
    }
  }
}
