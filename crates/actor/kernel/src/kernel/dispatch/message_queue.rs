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

//! The queue of normal messages that a mailbox reads, and the bounded queues
//! that implement it.

mod blocking_bounded_queue;
mod bounded_control_aware_queue;
mod bounded_priority_queue;
mod bounded_queue;
mod classified_envelope;
mod control_aware_queue;
mod control_message;
mod custom_queue;
mod custom_queue_use;
mod logger_queue;
mod message_priority;
mod message_queue_factory;
mod priority_queue;
mod push_wait_decision;
mod single_consumer;
mod unbounded_queue;
mod unstarted_offer;
mod unstarted_queue;

use alloc::vec::Vec;
use core::time::Duration;

use crate::kernel::message::Envelope;
use crate::kernel::sync::Arc;

pub use blocking_bounded_queue::BlockingBoundedQueue;
pub(crate) use blocking_bounded_queue::RoomSignal;
pub use bounded_control_aware_queue::BoundedControlAwareQueue;
pub use bounded_priority_queue::BoundedPriorityQueue;
pub use bounded_queue::BoundedQueue;
pub use classified_envelope::ClassifiedEnvelope;
pub use control_aware_queue::ControlAwareQueue;
pub use control_message::ControlMessage;
pub(crate) use custom_queue::CustomQueue;
pub(crate) use custom_queue_use::CustomQueueUse;
pub use logger_queue::LoggerQueue;
pub use message_priority::MessagePriority;
pub use message_queue_factory::MessageQueueFactory;
pub use priority_queue::PriorityQueue;
pub(crate) use push_wait_decision::PushWaitDecision;
pub(crate) use single_consumer::SingleConsumerQueue;
pub use unbounded_queue::UnboundedQueue;
pub(crate) use unstarted_offer::UnstartedOffer;
pub(crate) use unstarted_queue::{host_can_block, Moved, UnstartedQueue};

#[cfg(test)]
#[path = "message_queue_test.rs"]
mod tests;

/// The queue of normal messages behind one mailbox, or behind the mailboxes
/// of a balancing team that share it.
///
/// Mirrors `org.apache.pekko.dispatch.MessageQueue`. The mailbox decides
/// whether it is closed, not its queue, so mailboxes that close one by one can
/// share a queue. A queue learns of the close only if it
/// [closes on its drain](Self::closes_on_drain). The adaptor may pass its own
/// queue through a [`MessageQueueFactory`].
///
/// Putting an envelope on the queue takes two steps, so that no user code runs
/// inside a lock (invariant I16): [`classify`](Self::classify) runs outside
/// every lock and may call a function the user gave the queue;
/// [`enqueue_classified`](Self::enqueue_classified) runs inside the queue's
/// lock, where it has one. The mailbox holds no lock of its own around any
/// call into a queue (matching Pekko's `Mailbox.scala:106`, `:354-368`): on a
/// queue that [closes on its drain](Self::closes_on_drain) the queue itself
/// rejects late senders, and on any other a sender that finishes after a
/// concurrent close drains what arrived late and routes it to dead letters.
///
/// Two Pekko-aligned exceptions apply outside the mailbox itself: an unstarted
/// actor moves kept envelopes under a re-entrant lock on blocking hosts
/// (`RepointableActorRef.scala:224-250`, `:267-290`), and
/// `CallingThreadDispatcher` runs the actor under its per-actor lock. A custom
/// queue may send any message, including a stop or a watch, to its own actor
/// from every method, including during that move.
///
/// # Re-entrancy Contract for Custom Implementations
///
/// `Mailbox::close` calls [`drain`](Self::drain) immediately without waiting
/// for concurrent or in-progress senders (matching Apache Pekko v2.0.0
/// `Mailbox.scala:106`, `:354-368`). Consequently, a custom `MessageQueue`
/// **must not** hold a non-reentrant lock (such as a `Mutex` or `LockCell`)
/// across any callback into the actor system — for example, stopping its own
/// actor on `CallingThreadDispatcher`, sending messages, or invoking user hooks
/// that can synchronously trigger `Mailbox::close` and re-enter
/// [`drain`](Self::drain) (or any other queue method) on the same thread.
/// Release internal queue locks before invoking external callbacks, or use a
/// re-entrant synchronization discipline.
pub trait MessageQueue: Send + Sync {
  /// Gives `envelope` its place before it is queued. The default gives every
  /// envelope the same priority, for a queue that keeps arrival order.
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    ClassifiedEnvelope::new(envelope, MessagePriority::new(0))
  }

  /// Puts a classified envelope on the queue, or hands the envelope back when
  /// the queue has no room or is closed. A rejected envelope goes to dead
  /// letters.
  ///
  /// # Errors
  ///
  /// Returns the envelope when a bounded queue is full, or when the queue
  /// [closes on its drain](Self::closes_on_drain) and was drained.
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope>;

  /// Classifies `envelope` and puts it on the queue.
  ///
  /// # Errors
  ///
  /// Returns the envelope when
  /// [`enqueue_classified`](Self::enqueue_classified) does.
  fn enqueue(&self, envelope: Envelope) -> Result<(), Envelope> {
    self.enqueue_classified(self.classify(envelope))
  }

  /// Waits until this queue may have room for an envelope it refused as
  /// full, and answers whether the sender should offer it again.
  ///
  /// Pekko has no function of its own for this: its bounded queue waits for
  /// `pushTimeOut` inside `BlockingQueue.offer(handle, timeout)`
  /// (`BoundedQueueBasedMessageQueue.enqueue`). A sender that waited inside
  /// its offer would hold up the closer and the consumer, so the mailbox
  /// calls this outside the offer and then offers again the same way it did
  /// before, and looks at whether the mailbox is closed as well as at the room.
  ///
  /// `spent` is how long this send has already waited; the queue adds the
  /// time it waits now. `false` means the sender waits no more: the push
  /// time-out is used up, or the queue cannot wait at all (a host without a
  /// wait clock or signal, or a queue that can never have room), and the
  /// mailbox sends the envelope to dead letters. `true` does not promise
  /// room: it means the sender offers again, looks again at whether the
  /// mailbox closed, and may find the queue full again and wait once more. A
  /// queue that waits returns after a `dequeue` made room, and after
  /// [`wake_waiting_senders`](Self::wake_waiting_senders).
  ///
  /// The default does not wait and returns `false`: a push time-out of zero.
  fn wait_for_room(&self, _spent: &mut Duration) -> bool {
    false
  }

  /// Wakes every sender waiting in [`wait_for_room`](Self::wait_for_room).
  ///
  /// Pekko has no function of its own for this either: a closing mailbox
  /// drains its `LinkedBlockingQueue`, and the drain signals `notFull`. A
  /// fraktor mailbox calls this after the drain; each woken sender then finds
  /// the mailbox closed. The default has no waiting senders
  /// and does nothing.
  fn wake_waiting_senders(&self) {}

  /// Takes the next envelope, if there is one.
  fn dequeue(&self) -> Option<Envelope>;

  /// Returns whether the queue holds an envelope.
  fn has_messages(&self) -> bool;

  /// Returns whether the calling thread's own queue holds an envelope.
  ///
  /// Non-calling-thread queues share one queue and return
  /// [`has_messages`](Self::has_messages).
  fn has_own_messages(&self) -> bool {
    self.has_messages()
  }

  /// Moves envelopes queued by other threads into the calling thread's queue
  /// when a calling-thread mailbox resumes (`CallingThreadDispatcher.scala:117-133`, #2613).
  fn gather_other_threads(&self) {}

  /// Returns the calling context key used to partition per-thread queues
  /// (#2613).
  fn calling_context_key(&self) -> usize {
    0
  }

  /// Returns whether `context` is already inside a calling-thread enqueue
  /// admission on this queue, so nested reentrant sends on the same thread do
  /// not block behind a concurrent `resume`.
  fn is_calling_context_admitted(&self, _context: usize) -> bool {
    false
  }

  /// Records entry of `context` into a calling-thread enqueue admission.
  fn enter_calling_admission(&self, _context: usize) {}

  /// Records exit of `context` from a calling-thread enqueue admission.
  fn leave_calling_admission(&self, _context: usize) {}

  /// Returns how many envelopes the queue holds.
  fn number_of_messages(&self) -> usize;

  /// Takes every envelope, in the order `dequeue` would return them.
  ///
  /// A mailbox with a queue of its own calls this when it closes and sends
  /// what it gets to dead letters (Pekko's `cleanUp`).
  ///
  /// The drain may also close the queue for good, as that of the default
  /// queue does, and the queue then hands back every envelope that comes
  /// later. Ask [`closes_on_drain`](Self::closes_on_drain) before you empty
  /// a queue that is to be used again, or give the queue of a stopped actor
  /// to another one.
  ///
  /// Because `Mailbox::close` calls `drain` immediately without waiting for
  /// senders (`Mailbox.scala:106`, `:354-368`), `drain` may be re-entered
  /// synchronously on the same thread if another queue method calls back into
  /// the actor system (e.g., stopping its own actor on
  /// `CallingThreadDispatcher`). Implementations must not hold a non-reentrant
  /// lock across such callbacks.
  fn drain(&self) -> Vec<Envelope>;

  /// Returns whether [`drain`](Self::drain) also closes the queue for good:
  /// an envelope that comes after it is handed back, also to a sender that
  /// was on its way when the drain ran.
  ///
  /// A closing mailbox must not leave an envelope behind on its queue. It
  /// never waits for senders inside a custom queue: a queue that returns
  /// `true` turns late senders away on its own, and for any other queue a
  /// sender that completes after the close drains any late envelopes to dead
  /// letters.
  ///
  /// The mailbox cannot check the answer. If a queue returns `true` and
  /// still takes an envelope after its drain, the envelope is lost: nobody
  /// reads the queue of a closed mailbox, so it reaches neither the actor
  /// nor dead letters. A queue that wraps another one and forwards `drain`
  /// forwards this too.
  fn closes_on_drain(&self) -> bool {
    false
  }

  /// Puts `envelopes` at the front of the queue, keeping their order, ahead
  /// of everything already queued (Pekko's `DequeBasedMessageQueue.enqueueFirst`,
  /// which `unstashAll` uses). The default cannot, and hands them back.
  ///
  /// # Errors
  ///
  /// Returns the envelopes when the queue cannot put them first.
  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    Err(envelopes)
  }
}

impl<T: MessageQueue + ?Sized> MessageQueue for Arc<T> {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    (**self).classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    (**self).enqueue_classified(envelope)
  }

  fn enqueue(&self, envelope: Envelope) -> Result<(), Envelope> {
    (**self).enqueue(envelope)
  }

  fn wait_for_room(&self, spent: &mut Duration) -> bool {
    (**self).wait_for_room(spent)
  }

  fn wake_waiting_senders(&self) {
    (**self).wake_waiting_senders();
  }

  fn dequeue(&self) -> Option<Envelope> {
    (**self).dequeue()
  }

  fn has_messages(&self) -> bool {
    (**self).has_messages()
  }

  fn has_own_messages(&self) -> bool {
    (**self).has_own_messages()
  }

  fn gather_other_threads(&self) {
    (**self).gather_other_threads();
  }

  fn calling_context_key(&self) -> usize {
    (**self).calling_context_key()
  }

  fn is_calling_context_admitted(&self, context: usize) -> bool {
    (**self).is_calling_context_admitted(context)
  }

  fn enter_calling_admission(&self, context: usize) {
    (**self).enter_calling_admission(context);
  }

  fn leave_calling_admission(&self, context: usize) {
    (**self).leave_calling_admission(context);
  }

  fn number_of_messages(&self) -> usize {
    (**self).number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    (**self).drain()
  }

  fn closes_on_drain(&self) -> bool {
    (**self).closes_on_drain()
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    (**self).enqueue_first(envelopes)
  }
}
