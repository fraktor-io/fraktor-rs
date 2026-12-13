// SPDX-License-Identifier: Apache-2.0

//! A port lock that panics, instead of hanging, when the context that holds
//! it takes it again (#1294).

use alloc::boxed::Box;

use fraktor_actor_port::sync::RawLock;

use crate::{context::host_context, owner_record::OwnerRecord};

/// Wraps any [`RawLock`] and remembers the context that holds it.
///
/// A second `lock` from the holding context panics with the lock's name
/// before it reaches the inner lock, which would spin or block forever. The
/// `RawLock` contract already allows the panic ("it may panic, or block
/// forever, but it must not enter"), so the wrapper changes no contract.
///
/// A host that names no context gives the record nothing to compare, and the
/// lock then behaves as the inner lock does.
pub struct OwnerCheckedLock {
  inner: Box<dyn RawLock>,
  owner: OwnerRecord,
  name: &'static str,
  context: fn() -> Option<usize>,
}

impl OwnerCheckedLock {
  /// Wraps `inner`, naming the context through the linked execution host.
  pub fn new(inner: Box<dyn RawLock>, name: &'static str) -> Self {
    Self::with_context(inner, name, host_context)
  }

  /// Wraps `inner`, naming the context with `context`. A host without
  /// context names is `|| None`.
  pub fn with_context(inner: Box<dyn RawLock>, name: &'static str, context: fn() -> Option<usize>) -> Self {
    Self { inner, owner: OwnerRecord::new(), name, context }
  }

  #[cold]
  #[inline(never)]
  fn reentered(&self, context: usize) -> ! {
    panic!("lock `{}` taken again by execution context {} that already holds it (re-entrant lock)", self.name, context)
  }
}

// SAFETY: every section runs inside the inner lock's section, which keeps
// the inner lock's mutual exclusion, ordering and unwind release. The
// wrapper only adds a panic before the inner lock is asked, which the
// contract allows for a nested call.
unsafe impl RawLock for OwnerCheckedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    let context = (self.context)();
    if let Some(context) = context.filter(|_| self.owner.is_held_by(context)) {
      self.reentered(context);
    }
    self.inner.lock(&mut || {
      let _mark = self.owner.mark(context);
      section();
    });
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    let context = (self.context)();
    self.inner.try_lock(&mut || {
      let _mark = self.owner.mark(context);
      section();
    })
  }
}
