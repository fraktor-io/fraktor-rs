// SPDX-License-Identifier: Apache-2.0

//! The kernel of the link check. It knows the port and nothing else, and
//! reaches the execution host through `fraktor_actor_port::execution_host`,
//! which refers to the symbol one crate of the final binary defines.
//!
//! The system keeps the two behaviours the host decides (design §2.8): a
//! panic in the work of a permit is caught (a), and a call back into the
//! system from the context that holds the permit reuses it (b).

#![no_std]

extern crate alloc;

use alloc::boxed::Box;
use core::sync::atomic::{AtomicUsize, Ordering};

use fraktor_actor_port::execution_host;

/// What a system carries messages in. The kernel never looks inside it.
pub struct Envelope;

/// The boundary a system runs on.
pub trait ShardBoundary: Send + Sync {
  /// Names the execution context of the caller when the host names none.
  fn reentry_context_id(&self) -> Option<usize> {
    None
  }
}

/// What `ActorSystem::with_permit` did with the work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PermitOutcome {
  /// Took the permit and ran the work.
  Ran,
  /// The caller already held the permit, and the work ran under it.
  Reused,
  /// Another context holds the permit, or the caller is not named.
  Refused,
  /// The work panicked, and the host caught it.
  Caught,
}

const FREE: usize = usize::MAX;
// Marks a permit held by a context that has no name. A named context never
// gets `usize::MAX`; this fixture also treats `usize::MAX - 1` as unnamed.
const UNNAMED: usize = usize::MAX - 1;

/// An actor system reduced to its permit.
pub struct ActorSystem {
  boundary: Box<dyn ShardBoundary>,
  holder: AtomicUsize,
}

impl ActorSystem {
  /// The public constructor: a boundary and nothing else.
  pub fn new(boundary: impl ShardBoundary + 'static) -> Self {
    Self { boundary: Box::new(boundary), holder: AtomicUsize::new(FREE) }
  }

  /// The execution context the system tells the caller by.
  pub fn execution_context(&self) -> Option<usize> {
    execution_host().context_id().or_else(|| self.boundary.reentry_context_id())
  }

  /// Runs `work` under the system's permit.
  pub fn with_permit(&self, work: impl FnOnce(&Self)) -> PermitOutcome {
    let context = self.execution_context();
    if context.is_some_and(|id| self.holder.load(Ordering::Acquire) == id) {
      work(self);
      return PermitOutcome::Reused;
    }
    let mark = context.unwrap_or(UNNAMED);
    if self.holder.compare_exchange(FREE, mark, Ordering::AcqRel, Ordering::Acquire).is_err() {
      return PermitOutcome::Refused;
    }
    let _release = Release(&self.holder);
    let mut work = Some(work);
    let caught = execution_host().catch(&mut || {
      if let Some(work) = work.take() {
        work(self);
      }
    });
    match caught {
      | Ok(()) => PermitOutcome::Ran,
      | Err(_) => PermitOutcome::Caught,
    }
  }
}

/// Gives the permit back, also when the work unwinds past a host that does
/// not catch.
struct Release<'a>(&'a AtomicUsize);

impl Drop for Release<'_> {
  fn drop(&mut self) {
    self.0.store(FREE, Ordering::Release);
  }
}
