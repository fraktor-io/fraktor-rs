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

//! The state the dead letters handle and the executor share, and the
//! routing rules that turn an undeliverable message into a dead letter
//! event.

#[cfg(test)]
#[path = "dead_letters_shared_test.rs"]
mod tests;

use alloc::collections::BTreeSet;
use core::any::TypeId;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_ref_provider::DeadLetterUnwrapper;
use crate::kernel::actor::actor_selection::ActorSelectionMessage;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
use crate::kernel::actor::death_watch::AddressTerminated;
#[cfg(feature = "test-support")]
use crate::kernel::actor::logging::EventSink;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::DeadLetterKind;
use crate::kernel::actor::ActorIdentity;
use crate::kernel::actor::Identify;
use crate::kernel::actor::PoisonPill;
use crate::kernel::actor::Terminated;
use crate::kernel::dispatch::mailbox::Refusal;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::event::EventStreamBusWeak;
use crate::kernel::message::{Message, UntakenMessage};
use crate::kernel::pattern::backoff::{ResetRestartCount, StartChild};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_domain::dispatch::mailbox::{
  ClosedSystemMessageRoute, EmptyReferenceRoute, EmptyReferenceSystemRoute, EnvelopePayloadClass,
  RejectedEnvelopeRoute, SelectionCarriage,
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::DeadLetterTrampoline;

/// The state behind the dead letters handle.
///
/// The handle is a function reference whose handler runs wherever a sender
/// posts to it, and the executor routes to the same rules when a delivery
/// finds no actor, so the two keep their shared facts here instead of in
/// the executor: the weak handle of the event stream's subscription table,
/// which is filled in once the system has built its stream, and the table
/// of payload types registered for suppression; under the `test-support`
/// feature, also the event sink that is handed every published
/// `DeadLetter`. The bus is filled in
/// once, when the system is built, so it sits in a `spin::Once` that
/// publishing reads without a lock. The suppression table sits behind a
/// lock because a function reference must be `Send + Sync`, the
/// handler never borrows the executor, and payload types can be
/// registered at any time.
use alloc::boxed::Box;
use core::any::Any;
#[cfg(feature = "test-support")]
use core::mem;
pub(crate) struct DeadLettersShared {
  bus: spin::Once<EventStreamBusWeak>,
  suppression: LockCell<BTreeSet<TypeId>>,
  trampoline: LockCell<Option<Arc<dyn DeadLetterTrampoline>>>,
  unwrapper: spin::Once<Arc<dyn DeadLetterUnwrapper>>,
  #[cfg(feature = "test-support")]
  sink: LockCell<Option<Arc<dyn EventSink>>>,
}

impl DeadLettersShared {
  /// Creates the shared state with the kernel's own suppressed types
  /// already registered.
  ///
  /// Mirrors the `isSuppressed` knowledge Pekko's dead letter handling
  /// carries: a `Terminated` notice, the `PoisonPill` control message, and
  /// `SuppressedDeadLetter` are never counted as fresh dead letters.
  /// `DeadLetter` itself does not mix in `DeadLetterSuppression`
  /// (`ActorRef.scala:564`): `route_undeliverable` drops a `DeadLetter`
  /// explicitly for a closed mailbox, while an `ActorSelectionMessage` carrying
  /// a `DeadLetter` wraps it in an outer `DeadLetter` (`ActorRef.scala:675-685`).
  /// `Kill` has no place here: Pekko's `Kill` does not mix in
  /// `DeadLetterSuppression` (`Actor.scala:61`), so an undeliverable `Kill`
  /// is published as a plain `DeadLetter`. The back-off supervisor's own
  /// timer messages, `StartChild` and `ResetRestartCount`, mix it in
  /// (`BackoffSupervisor.scala:92, 98`) and are only `pub(crate)`, so the
  /// kernel registers them here before any of them is scheduled.
  pub(crate) fn new() -> Self {
    let mut suppression = BTreeSet::new();
    suppression.insert(TypeId::of::<Terminated>());
    suppression.insert(TypeId::of::<AddressTerminated>());
    suppression.insert(TypeId::of::<PoisonPill>());
    suppression.insert(TypeId::of::<SuppressedDeadLetter>());
    suppression.insert(TypeId::of::<StartChild>());
    suppression.insert(TypeId::of::<ResetRestartCount>());
    Self {
      bus: spin::Once::new(),
      unwrapper: spin::Once::new(),
      suppression: LockCell::new(SpinLockFactory.new_lock(), "DeadLettersShared::suppression", suppression),
      trampoline: LockCell::new(SpinLockFactory.new_lock(), "DeadLettersShared::trampoline", None),
      #[cfg(feature = "test-support")]
      sink: LockCell::new(SpinLockFactory.new_lock(), "DeadLettersShared::sink", None),
    }
  }

  /// Installs the trampoline every publication runs through, replacing
  /// the one installed before.
  ///
  /// The executor installs the kernel's own trampoline when it is
  /// created, and a system built with another trampoline replaces it
  /// before any actor starts. A publication that happens before the
  /// first installation runs where it was raised, as publications did
  /// before the trampoline existed.
  pub(crate) fn set_dead_letter_trampoline(&self, trampoline: Arc<dyn DeadLetterTrampoline>) {
    // The replaced trampoline is taken out and dropped after the lock is
    // released: dropping it while the lock is held could publish a dead
    // letter from its drop, which would take the same lock again.
    let replaced = self.trampoline.with(|slot| slot.replace(trampoline));
    drop(replaced);
  }

  /// Updates the sink for routed dead letters. A stream subscriber already
  /// receives them through its subscription.
  #[cfg(feature = "test-support")]
  pub(crate) fn set_event_sink(&self, sink: Arc<dyn EventSink>) {
    let replacement = sink.handles_routed_dead_letters().then_some(sink);
    let replaced = self.sink.with(|slot| mem::replace(slot, replacement));
    drop(replaced);
  }

  /// Records the subscription table the routing rules publish to.
  ///
  /// The system calls this once, when it builds its event stream; a
  /// later call keeps the first table.
  pub(crate) fn set_bus(&self, bus: EventStreamBusWeak) {
    self.bus.call_once(|| bus);
  }

  /// Installs what takes the messages out of the envelopes of the provider of the system.
  ///
  /// The system calls this once, when it is built; a later call keeps the first one.
  pub(crate) fn set_unwrapper(&self, unwrapper: Arc<dyn DeadLetterUnwrapper>) {
    self.unwrapper.call_once(|| unwrapper);
  }

  /// Registers the payload type `id` for suppression.
  pub(crate) fn register_suppression(&self, id: TypeId) {
    self.suppression.with(|suppression| suppression.insert(id));
  }

  /// Returns whether the payload of `message` is marked for suppression.
  ///
  /// The payload type is looked up in the registered table: a payload that
  /// merely carries the same text as a control message is an ordinary
  /// message of its own type and is still reported. The kinds of a system
  /// message are one type here, so its kind decides
  /// (`SystemMessage.scala:247, 280-285`).
  pub(crate) fn is_suppressed(&self, message: &Message) -> bool {
    if let Some(system) = message.downcast_ref::<SystemMessage>() {
      return ClosedSystemMessageRoute::is_suppressed_system_dead_letter(system.closed_kind());
    }
    let id = message.marker_type_id();
    self.suppression.with(|suppression| suppression.contains(&id))
  }

  /// Returns the class of `message` that the routing rules tell apart.
  fn payload_class(&self, message: &Message) -> EnvelopePayloadClass {
    if message.is::<DeadLetter>() {
      EnvelopePayloadClass::DeadLetter
    } else if message.is::<SuppressedDeadLetter>() {
      EnvelopePayloadClass::SuppressedDeadLetter
    } else if message.is::<Identify>() {
      EnvelopePayloadClass::Identify
    } else if self.is_suppressed(message) {
      EnvelopePayloadClass::Suppressed
    } else {
      EnvelopePayloadClass::Plain
    }
  }

  /// Routes a message whose delivery found no actor.
  ///
  /// Mirrors `LocalActorRef.!` handing the message to the dead letters
  /// provider together with the mailbox clean-up rules: a `DeadLetter`
  /// addressed to a stopped actor is dropped, never published, so a
  /// subscriber that stopped while subscribed to dead letters cannot make
  /// dead letters circulate for ever (`dispatch/Mailboxes.scala:69-72`). A
  /// full mailbox of a live actor does not look at what it refuses, and the
  /// `DeadLetter` becomes the message of another one
  /// (`dispatch/Mailbox.scala:436-450`). Any other message is published once:
  /// a suppressed payload as a [`SuppressedDeadLetter`] naming the dead
  /// letters handle as the reference that processed it, and any other
  /// payload as a [`DeadLetter`] naming the actor it was addressed to.
  ///
  /// This and the other entries of the rules name `dead_letters` for a message
  /// without a sender (`ActorRef.scala:661, 684, 695, 714`). They take a message
  /// that was made from a dead letter for that dead letter, which is what a
  /// subscriber of Pekko is told.
  ///
  /// Each entry keeps a handle of the message behind everything that it does,
  /// also when a subscriber panics. Nobody else may have kept it, and Pekko
  /// leaves it to the garbage collector then, which fails nobody. So a panic
  /// of its drop stays inside, and the system of `dead_letters` logs it.
  pub(crate) fn route_undeliverable(
    &self,
    message: Message,
    sender: ActorRef,
    recipient: ActorRef,
    refusal: Refusal,
    dead_letters: &ActorRef,
  ) {
    let message = message.into_refused(dead_letters);
    UntakenMessage::new(message, || dead_letters.system_tables())
      .lend(|message| self.take_undeliverable(message, sender, recipient, refusal, dead_letters));
  }

  fn take_undeliverable(
    &self,
    message: &Message,
    sender: ActorRef,
    recipient: ActorRef,
    refusal: Refusal,
    dead_letters: &ActorRef,
  ) {
    let sender = sender.or_dead_letters(|| dead_letters.clone());
    // The mailbox of dead letters tells the dead letters handle a
    // `DeadLetter`, whose selection the handle unwraps (`Mailboxes.scala:71`,
    // `ActorRef.scala:705-714`).
    if message.is::<ActorSelectionMessage>() {
      self.special_handle_at_dead_letters(message, sender, dead_letters);
      return;
    }
    if Self::handle_watch(message, dead_letters) {
      return;
    }
    let class = self.payload_class(message);
    let route = match refusal {
      | Refusal::Closed => RejectedEnvelopeRoute::decide(class),
      | Refusal::Full => RejectedEnvelopeRoute::decide_full(class),
    };
    match route {
      | RejectedEnvelopeRoute::Drop => {},
      | RejectedEnvelopeRoute::WrapInPlainDeadLetter => {
        if let Some(suppressed) = message.downcast_ref::<SuppressedDeadLetter>() {
          // A suppressed event that itself could not be delivered (for example
          // to a subscriber that stopped while subscribed) is published once
          // more, wrapped in a `DeadLetter` naming the actor it was addressed
          // to. Republishing it as a fresh `SuppressedDeadLetter` would fail
          // the same delivery again and circulate for ever; wrapped in a
          // `DeadLetter` it is dropped by the rule above when its own delivery
          // finds a closed mailbox, so the chain ends.
          let suppressed = suppressed.clone();
          self.publish_dead_letter(DeadLetter::new(suppressed, sender, recipient), dead_letters);
        }
      },
      | RejectedEnvelopeRoute::ReplyEmptyIdentity => {
        if let Some(identify) = message.downcast_ref::<Identify>() {
          // `Identify` is not suppressed, but a delivery that found no actor
          // still answers it as Pekko's empty reference does: the reply names
          // no actor and is sent from the dead letters handle, and no
          // `DeadLetter` is published for the request.
          Self::reply_identity(identify, &sender, dead_letters);
        }
      },
      | RejectedEnvelopeRoute::PublishSuppressedDeadLetter => {
        let event = SuppressedDeadLetter::from_message(message.clone(), sender, dead_letters.clone());
        self.publish(event, dead_letters);
      },
      | RejectedEnvelopeRoute::PublishPlainDeadLetter => {
        self.publish_dead_letter(DeadLetter::from_message(message.clone(), sender, recipient), dead_letters);
      },
    }
  }

  /// Routes a message that reached the dead letters handle itself.
  ///
  /// Mirrors `DeadLetterActorRef.!`: a `DeadLetter` is published as it is,
  /// keeping the recipient it already names, unless its own message is
  /// suppressed, in which case a [`SuppressedDeadLetter`] naming the dead
  /// letters handle is published instead. Any other message is wrapped:
  /// suppressed payloads as a `SuppressedDeadLetter`, the rest as a
  /// `DeadLetter`, both naming the dead letters handle as the recipient.
  ///
  /// The envelope of a remote provider is opened first, whether it comes as it is or in a `DeadLetter`
  /// (`RemoteActorRefProvider.scala:134-148`).
  pub(crate) fn route_at_dead_letters(&self, message: Message, sender: ActorRef, dead_letters: &ActorRef) {
    let message = message.into_refused(dead_letters);
    let system = || dead_letters.system_tables();
    UntakenMessage::new(message, system).lend(|message| {
      let carried = message.downcast_ref::<DeadLetter>().map_or(message, DeadLetter::message);
      match self.unwrapper.get().and_then(|unwrapper| unwrapper.unwrap(carried, dead_letters)) {
        | Some(unwrapped) => UntakenMessage::new(Message::new(unwrapped), system)
          .lend(|message| self.take_at_dead_letters(message, sender, dead_letters)),
        | None => self.take_at_dead_letters(message, sender, dead_letters),
      }
    });
  }

  fn take_at_dead_letters(&self, message: &Message, sender: ActorRef, dead_letters: &ActorRef) {
    let sender = sender.or_dead_letters(|| dead_letters.clone());
    if let Some(dead) = message.downcast_ref::<DeadLetter>() {
      let dead = dead.clone();
      if self.special_handle_at_dead_letters(dead.message(), dead.sender().clone(), dead_letters) {
        return;
      }
      self.publish_dead_letter(dead, dead_letters);
      return;
    }
    if self.special_handle_at_dead_letters(message, sender.clone(), dead_letters) {
      return;
    }
    self.publish_dead_letter(DeadLetter::from_message(message.clone(), sender, dead_letters.clone()), dead_letters);
  }

  /// Does what `nobody`, a reference that names no actor or the dead letters handle, does with a
  /// `Watch` or an `Unwatch` that it is told, and returns whether `message` is one.
  ///
  /// A `Watch` tells its watcher that the actor is gone, and an `Unwatch` is ignored
  /// (`ActorRef.scala:664-671, 717-724`). Either comes as a message when a transport drops the
  /// envelope it was in, and is never published.
  fn handle_watch(message: &Message, nobody: &ActorRef) -> bool {
    let Some(system) = message.downcast_ref::<SystemMessage>() else {
      return false;
    };
    let SystemMessage::Watch { watchee, watcher } = system else {
      return matches!(system, SystemMessage::Unwatch { .. });
    };
    let (is_watchee, is_watcher) = (watchee.compare_to(nobody).is_eq(), watcher.compare_to(nobody).is_eq());
    let route = if nobody.is_dead_letters() {
      EmptyReferenceSystemRoute::decide_at_dead_letters(system.closed_kind(), is_watchee, is_watcher)
    } else {
      EmptyReferenceSystemRoute::decide(system.closed_kind(), is_watchee, is_watcher)
    };
    if route == EmptyReferenceSystemRoute::ReplyDeathWatchNotification {
      watcher.send_death_watch_notification(watchee, false, false);
    }
    true
  }

  /// Mirrors `DeadLetterActorRef.specialHandle` (`ActorRef.scala:717-724`) and the
  /// `EmptyLocalActorRef.specialHandle` below it (`ActorRef.scala:664-692`), as
  /// invoked by `DeadLetterActorRef.!` (`ActorRef.scala:705-714`).
  fn special_handle_at_dead_letters(&self, message: &Message, sender: ActorRef, dead_letters: &ActorRef) -> bool {
    if Self::handle_watch(message, dead_letters) {
      return true;
    }
    if let Some(identify) = message.downcast_ref::<Identify>() {
      Self::reply_identity(identify, &sender, dead_letters);
      return true;
    }
    if let Some(selection) = message.downcast_ref::<ActorSelectionMessage>() {
      if let Some(identify) = selection.message().downcast_ref::<Identify>() {
        if !selection.wildcard_fan_out() {
          Self::reply_identity(identify, &sender, dead_letters);
        }
        return true;
      }
      if self.is_suppressed(selection.message()) {
        let event = SuppressedDeadLetter::from_message(selection.message().clone(), sender, dead_letters.clone());
        self.publish(event, dead_letters);
      } else {
        self.publish_dead_letter(
          DeadLetter::from_message(selection.message().clone(), sender, dead_letters.clone()),
          dead_letters,
        );
      }
      return true;
    }
    if self.is_suppressed(message) {
      let event = SuppressedDeadLetter::from_message(message.clone(), sender, dead_letters.clone());
      self.publish(event, dead_letters);
      return true;
    }
    false
  }

  /// Routes a message whose selection resolved to nothing.
  ///
  /// The empty reference for the unresolved path is both the recipient of
  /// a `DeadLetter` and the reference that processed a suppressed payload,
  /// which is why the selection case of `SupressionSpec` compares only the
  /// message: the reference is freshly made for this delivery. An
  /// `Identify` for an unresolved path is answered with
  /// `ActorIdentity(_, None)` from the dead letters handle instead.
  pub(crate) fn route_unresolved(&self, message: Message, sender: ActorRef, empty: ActorRef, dead_letters: &ActorRef) {
    let sender = sender.or_dead_letters(|| dead_letters.clone());
    let route = EmptyReferenceRoute::decide(false, SelectionCarriage::Selected, self.payload_class(&message));
    UntakenMessage::new(message, || dead_letters.system_tables())
      .lend(|message| self.take_empty_route(route, message, sender, empty, dead_letters));
  }

  /// Routes a message told to `empty`, a reference whose path named no actor.
  ///
  /// Mirrors `EmptyLocalActorRef.!` (`ActorRef.scala:656-692`): an `Identify`
  /// is answered, the message of a selection is published, and any other
  /// message is published once. A `DeadLetter` is not published again, so that
  /// dead letters do not circulate, but what it carries is still answered or
  /// published when it is an `Identify`, a selection or a suppressed payload.
  /// Each event names `empty` as the recipient.
  pub(crate) fn route_at_empty(&self, message: Message, sender: ActorRef, empty: ActorRef, dead_letters: &ActorRef) {
    let message = message.into_refused(dead_letters);
    UntakenMessage::new(message, || dead_letters.system_tables())
      .lend(|message| self.take_at_empty(message, sender, empty, dead_letters));
  }

  fn take_at_empty(&self, message: &Message, sender: ActorRef, empty: ActorRef, dead_letters: &ActorRef) {
    let sender = sender.or_dead_letters(|| dead_letters.clone());
    let dead = message.downcast_ref::<DeadLetter>().map(|dead| (dead.message(), dead.sender().clone()));
    let in_dead_letter = dead.is_some();
    let (message, sender) = dead.unwrap_or((message, sender));
    if Self::handle_watch(message, &empty) {
      return;
    }
    let selected = message.downcast_ref::<ActorSelectionMessage>().map(|selection| {
      let carriage =
        if selection.wildcard_fan_out() { SelectionCarriage::FannedOut } else { SelectionCarriage::Selected };
      (carriage, selection.message())
    });
    let (carriage, message) = selected.unwrap_or((SelectionCarriage::Direct, message));
    let route = EmptyReferenceRoute::decide(in_dead_letter, carriage, self.payload_class(message));
    self.take_empty_route(route, message, sender, empty, dead_letters);
  }

  /// Publishes `message`, a suppressed system message sent to `nobody`, a
  /// reference whose path named no actor or the dead letters handle itself.
  ///
  /// `EmptyLocalActorRef.sendSystemMessage` names `deadLetters` as the sender
  /// and itself as the recipient (`ActorRef.scala:651-654, 688-696`).
  pub(crate) fn publish_system_at_nobody(&self, message: SystemMessage, nobody: ActorRef, dead_letters: &ActorRef) {
    let event = SuppressedDeadLetter::from_message(Message::with_display(message), dead_letters.clone(), nobody);
    self.publish(event, dead_letters);
  }

  /// Does what `route` says with `message` for the reference `empty`.
  fn take_empty_route(
    &self,
    route: EmptyReferenceRoute,
    message: &Message,
    sender: ActorRef,
    empty: ActorRef,
    dead_letters: &ActorRef,
  ) {
    match route {
      | EmptyReferenceRoute::Ignore => {},
      | EmptyReferenceRoute::ReplyEmptyIdentity => {
        if let Some(identify) = message.downcast_ref::<Identify>() {
          Self::reply_identity(identify, &sender, dead_letters);
        }
      },
      | EmptyReferenceRoute::PublishSuppressedDeadLetter => {
        self.publish(SuppressedDeadLetter::from_message(message.clone(), sender, empty), dead_letters);
      },
      | EmptyReferenceRoute::PublishPlainDeadLetter => {
        self.publish_dead_letter(DeadLetter::from_message(message.clone(), sender, empty), dead_letters);
      },
    }
  }

  /// Answers `identify` with `ActorIdentity(_, None)` from the dead letters
  /// handle, as Pekko's dead letter and empty references do.
  pub(crate) fn reply_identity(identify: &Identify, reply_to: &ActorRef, dead_letters: &ActorRef) {
    reply_to.tell(ActorIdentity::from_message(identify.message_id().clone(), None), dead_letters.clone());
  }

  /// Routes a system message whose delivery met a closed mailbox.
  ///
  /// Mirrors the dead letter mailbox's `systemEnqueue` handing the
  /// message to the dead letters handle, which publishes it under the
  /// dead letter rules: a suppressed kind (`Terminate` and
  /// `DeathWatchNotification`, which is the suppressed kind in Pekko) as
  /// a [`SuppressedDeadLetter`] naming the dead letters handle as the
  /// reference that processed it, and every other kind as a
  /// [`DeadLetter`] whose sender and recipient are both the closed
  /// mailbox's owner, because a system message has no sender of its own.
  ///
  /// `Watch` and `Unwatch` never reach here: the executor answers a
  /// `Watch` to a closed mailbox with a `DeathWatchNotification` and
  /// drops an `Unwatch`, so neither becomes a dead letter.
  pub(crate) fn route_system_undeliverable(
    &self,
    message: SystemMessage,
    recipient: ActorRef,
    dead_letters: &ActorRef,
  ) {
    if ClosedSystemMessageRoute::is_suppressed_system_dead_letter(message.closed_kind()) {
      let message = Message::with_display(message);
      self.publish(SuppressedDeadLetter::from_message(message, recipient, dead_letters.clone()), dead_letters);
    } else {
      let dead = DeadLetter::from_message(Message::with_display(message), recipient.clone(), recipient);
      self.publish_dead_letter(dead, dead_letters);
    }
  }

  /// Publishes `event` through the trampoline.
  fn publish<E: Any + Send + Sync>(&self, event: E, dead_letters: &ActorRef) {
    self.publish_then(event, dead_letters, |_| {});
  }

  /// Publishes `event` through the trampoline, and lends it to `then` behind the
  /// subscribers.
  ///
  /// The trampoline may run this behind another publication, when the send has
  /// returned, or may drop it without a run, when a subscriber before it panics.
  /// So the publication holds the event as the entries of the rules hold the
  /// message.
  fn publish_then<E: Any + Send + Sync>(
    &self,
    event: E,
    dead_letters: &ActorRef,
    then: impl FnOnce(&Message) + Send + 'static,
  ) {
    let dead_letters = dead_letters.clone();
    let event = UntakenMessage::new(Message::new(event), move || dead_letters.system_tables());
    let Some(bus) = self.bus.get().cloned() else {
      return;
    };
    let job = move || {
      event.lend(|event| {
        bus.deliver::<E>(event);
        then(event);
      });
    };
    let trampoline = self.trampoline.with(|trampoline| trampoline.clone());
    match trampoline {
      | Some(trampoline) => trampoline.run(Box::new(job)),
      | None => job(),
    }
  }

  /// Publishes `dead`.
  #[cfg(not(feature = "test-support"))]
  fn publish_dead_letter(&self, dead: DeadLetter, dead_letters: &ActorRef) {
    self.publish(dead, dead_letters);
  }

  /// Publishes `dead` and hands it to the installed event sink, with its
  /// kind.
  ///
  /// The sink is handed the dead letter in the same job, right after the
  /// event stream, so it sees exactly the dead letters the stream gets, as
  /// a subscriber would. A `Terminate` is not handed over: Pekko's
  /// `TestEventListener` skips it (`TestEventListener.scala:571`).
  #[cfg(feature = "test-support")]
  fn publish_dead_letter(&self, dead: DeadLetter, dead_letters: &ActorRef) {
    let sink = self.sink.with(|sink| sink.clone());
    let Some((sink, kind)) = sink.zip(DeadLetterKind::classify(&dead, dead_letters)) else {
      return self.publish(dead, dead_letters);
    };
    self.publish_then(dead, dead_letters, move |event| {
      if let Some(dead) = event.downcast_ref::<DeadLetter>() {
        sink.publish_dead_letter(dead, kind);
      }
    });
  }
}
