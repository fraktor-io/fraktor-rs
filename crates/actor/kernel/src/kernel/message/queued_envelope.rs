// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! An envelope that waits in a queue, inside the memory of its own message.

use alloc::boxed::Box;
use core::cell::UnsafeCell;
use core::marker::PhantomData;
use core::mem::{self, ManuallyDrop, MaybeUninit};
use core::ptr::{self, NonNull};

use crate::kernel::message::envelope::Envelope;

#[cfg(test)]
#[path = "queued_envelope_test.rs"]
mod tests;

/// An envelope and what its queue keeps with it to find the next one.
struct EnvelopeNode {
  link: usize,
  envelope: Envelope,
}

/// The place that every message has in its own allocation, for the envelope
/// that carries it through a queue. Only a [`QueuedEnvelope`] uses it.
pub(super) struct EnvelopePlace(UnsafeCell<MaybeUninit<EnvelopeNode>>);

// SAFETY: A shared place gives out its address and nothing else.
unsafe impl Sync for EnvelopePlace {}

impl EnvelopePlace {
  pub(super) const fn empty() -> Self {
    Self(UnsafeCell::new(MaybeUninit::uninit()))
  }

  fn node(&self) -> NonNull<EnvelopeNode> {
    NonNull::from(&self.0).cast()
  }
}

/// An envelope in a queue, with a link that the queue sets.
///
/// It owns a node as a `Box` does. The node lies in the allocation of the
/// envelope's own message, so a send allocates nothing beside the message.
/// Pekko keeps the links of a mailbox's system messages in the messages
/// themselves for the same reason, and forbids sending one system message to
/// two actors (`SystemMessage.scala:187-199`).
///
/// **One envelope in one place.** A user may send the same message to several
/// actors, and it has one place. So an envelope takes the place only while it
/// has the only handle on its message. Otherwise its node gets an allocation
/// of its own.
///
/// **A message that holds itself.** An envelope in the place of its message
/// has the only handle on the memory it lies in. That memory lives until
/// somebody takes the envelope out, and dropping a `QueuedEnvelope` does so.
pub(crate) struct QueuedEnvelope {
  node: NonNull<EnvelopeNode>,
  owned: PhantomData<EnvelopeNode>,
}

// SAFETY: It owns its node alone, as a `Box` does, and the envelope in there
// may be sent, as the assertion below checks.
unsafe impl Send for QueuedEnvelope {}

const _: () = {
  const fn may_be_sent<T: Send>() {}
  may_be_sent::<EnvelopeNode>();
};

impl QueuedEnvelope {
  /// What [`into_address`](Self::into_address) returns is a multiple of this.
  pub(crate) const ALIGNMENT: usize = mem::align_of::<EnvelopeNode>();

  pub(crate) fn new(envelope: Envelope) -> Self {
    let message = envelope.message();
    let node = if message.is_unshared() {
      message.place().node()
    } else {
      NonNull::from(Box::leak(Box::<EnvelopeNode>::new_uninit())).cast()
    };
    // SAFETY: Nobody else reads or writes there. A new box is unknown to
    // anybody else. A place is used only here and in `into_envelope`, by the
    // owner of an envelope with the only handle on the message. `envelope` is
    // one, and nobody can borrow its handle to copy it while this function
    // owns it. Whoever used the place before had the only handle, so every
    // other handle there has ever been since is a copy that was made, and
    // came to its thread, after that use. A holder of such a copy never
    // touches the place, so its last access needs no order with this write,
    // unlike the one that `Arc::get_mut` has to wait for.
    unsafe { node.write(EnvelopeNode { link: 0, envelope }) };
    Self { node, owned: PhantomData }
  }

  pub(crate) fn into_envelope(self) -> Envelope {
    let node = ManuallyDrop::new(self).node;
    // SAFETY: `new` wrote the node, and its owner is gone, so this read is
    // the last one.
    let EnvelopeNode { envelope, .. } = unsafe { node.read() };
    if node != envelope.message().place().node() {
      // SAFETY: A node outside the place of its message is in the box that
      // `new` made for it, and has just been moved out.
      drop(unsafe { Box::from_raw(node.cast::<MaybeUninit<EnvelopeNode>>().as_ptr()) });
    }
    envelope
  }

  pub(crate) fn link(&self) -> usize {
    // SAFETY: `new` wrote the node, and `self` owns it.
    unsafe { self.node.as_ref() }.link
  }

  pub(crate) fn set_link(&mut self, link: usize) {
    // SAFETY: `new` wrote the node, and `self` owns it.
    unsafe { self.node.as_mut() }.link = link;
  }

  /// Gives the node up and returns its address, which a queue can keep in an
  /// atomic word. The envelope leaks unless
  /// [`from_address`](Self::from_address) takes it back.
  pub(crate) fn into_address(self) -> usize {
    ManuallyDrop::new(self).node.as_ptr().expose_provenance()
  }

  /// Takes back a node that [`into_address`](Self::into_address) gave up.
  ///
  /// # Safety
  ///
  /// `address` is what `into_address` returned for a node that nobody has
  /// taken back since.
  pub(crate) unsafe fn from_address(address: usize) -> Self {
    // SAFETY: It is the address of a node, so it is not 0.
    let node = unsafe { NonNull::new_unchecked(ptr::with_exposed_provenance_mut(address)) };
    Self { node, owned: PhantomData }
  }
}

impl Drop for QueuedEnvelope {
  fn drop(&mut self) {
    drop(Self { node: self.node, owned: PhantomData }.into_envelope());
  }
}
