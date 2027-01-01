// SPDX-License-Identifier: Apache-2.0

//! Envelopes that a model tells apart by a number.

use alloc::vec;
use alloc::vec::Vec;

use loom::cell::UnsafeCell;

use fraktor_actor_domain::actor::Address;

use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::dispatch::mailbox::Refused;
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::Arc;

/// A message whose number loom watches: a reader that nothing orders after
/// the thread that wrote it is reported as a causality violation.
struct Numbered(UnsafeCell<u32>);

// SAFETY: the number is written once, before the message is shared, and loom
// checks that every read comes after that.
unsafe impl Send for Numbered {}
// SAFETY: as above.
unsafe impl Sync for Numbered {}

/// Returns an envelope with a message that says `number`, made by the caller.
pub(crate) fn numbered(number: u32) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "loom"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));
  Envelope::new(actor.clone(), Message::new(Numbered(UnsafeCell::new(number))), actor)
}

/// Reads the number that the thread that made `envelope` wrote.
pub(crate) fn number(envelope: &Envelope) -> u32 {
  let message = envelope.message().downcast_ref::<Numbered>().expect("a numbered message");
  // SAFETY: nobody writes the number once the message is shared.
  message.0.with(|number| unsafe { *number })
}

/// Returns every envelope that the mailbox handed back to a sender.
pub(crate) fn handed_back(refused: Refused) -> Vec<Envelope> {
  match refused {
    | Refused::Closed(envelope) | Refused::Full(envelope) | Refused::TimedOut(envelope) => vec![envelope],
    | Refused::Late(envelopes) => envelopes.into_inner(),
  }
}
