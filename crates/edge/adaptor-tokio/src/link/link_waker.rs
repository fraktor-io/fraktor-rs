// SPDX-License-Identifier: Apache-2.0

//! Wake-up of the gateway actor.

use std::sync::atomic::{AtomicBool, Ordering};

use fraktor_actor_kernel::kernel::actor::actor_ref::WeakActorRef;

use super::LinkEvent;

/// Keeps at most one [`LinkEvent::Ready`] of a link in the actor's mailbox.
pub(crate) struct LinkWaker {
  actor: WeakActorRef,
  pending: AtomicBool,
}

impl LinkWaker {
  pub(crate) const fn new(actor: WeakActorRef) -> Self {
    Self { actor, pending: AtomicBool::new(false) }
  }

  pub(super) fn wake(&self) {
    if !self.pending.swap(true, Ordering::AcqRel) {
      self.tell(LinkEvent::Ready);
    }
  }

  /// Allows the next wake-up. The actor calls this before it looks at the link, so that nothing
  /// arriving meanwhile goes unnoticed.
  pub(super) fn rearm(&self) {
    self.pending.swap(false, Ordering::AcqRel);
  }

  pub(super) fn tell(&self, event: LinkEvent) {
    if let Some(actor) = self.actor.upgrade() {
      actor.tell(event, actor.no_sender());
    }
  }
}
