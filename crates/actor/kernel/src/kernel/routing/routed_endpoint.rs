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

//! Direct-routing endpoint attached to a routed actor reference.

mod held_messages;
mod resizable_pool;
mod resize;

use alloc::boxed::Box;
use alloc::vec::Vec;

use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_selection::ActorSelectionMessage;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::dispatch::mailbox::Mailbox;
use crate::kernel::dispatch::mailbox::Refused;
use crate::kernel::dispatch::pool::SecondRefusal;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_host::{ignore_unwind, resume_panic};
use crate::kernel::executor::ActorCell;
use crate::kernel::message::Envelope;
use crate::kernel::message::Message;
use crate::kernel::message::UntakenMessage;
use crate::kernel::routing::management::AddRoutee;
use crate::kernel::routing::management::AdjustPoolSize;
use crate::kernel::routing::management::GetRoutees;
use crate::kernel::routing::management::RemoveRoutee;
use crate::kernel::routing::Resizer;
use crate::kernel::routing::Routee;
use crate::kernel::routing::Router;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use crate::kernel::user_value::UserValue;
use fraktor_actor_port::{sync::LockFactory, PanicPayload};
use held_messages::{HandOn, HeldMessages};
pub(crate) use resizable_pool::ResizablePool;
pub(crate) use resize::Resize;

#[cfg(test)]
#[path = "routed_endpoint_test.rs"]
mod tests;

/// Endpoint of a routed actor handle that bypasses the head mailbox for normal
/// messages while still forwarding management messages to the router head.
///
/// Mirrors `org.apache.pekko.routing.RoutedActorCell.sendMessage`. The
/// original swaps an immutable `Router` in a volatile field; the port
/// swaps an `Arc` of one under a lock held only for the swap, so the
/// routing logic and routees, which the user may write, are neither run
/// nor dropped while it is held.
use core::mem;
pub(crate) struct RoutedEndpoint {
  head_mailbox: Arc<Mailbox<ActorCell>>,
  buffer_until_idle: AtomicBool,
  router: LockCell<Arc<Router>>,
  dead_letters: ActorRef,
  resizable: Option<ResizablePool>,
  /// The router and the messages sent to it while it starts, with their
  /// senders, or `None` once it has started.
  starting: LockCell<Option<HeldMessages>>,
}

impl RoutedEndpoint {
  /// Returns whether routing delivers a message to the head
  /// (`RouterConfig.isManagementMessage` in Pekko).
  ///
  /// What the check of a management message read back stays one, whatever its type.
  pub(crate) fn is_management_message(message: &Message) -> bool {
    message.is_for_routing_head() || Self::is_of_management_type(message)
  }

  /// Returns whether the type of `message` is one that the head handles.
  fn is_of_management_type(message: &Message) -> bool {
    message.is_auto_received()
      || message.is::<ActorSelectionMessage>()
      || message.is::<GetRoutees>()
      || message.is::<AddRoutee>()
      || message.is::<RemoveRoutee>()
      || message.is::<AdjustPoolSize>()
      || message.is::<Resize>()
  }

  /// Creates a new `RoutedEndpoint` backed by `head_mailbox`, `router`, and
  /// `dead_letters`.
  pub(crate) fn new(head_mailbox: Arc<Mailbox<ActorCell>>, router: Router, dead_letters: ActorRef) -> Self {
    let buffering = !head_mailbox.is_started();
    if buffering {
      head_mailbox.mark_routing_head();
    }
    let buffer_until_idle = AtomicBool::new(buffering);
    let router = LockCell::new(SpinLockFactory.new_lock(), "RoutedEndpoint::router", Arc::new(router));
    let starting = LockCell::new(SpinLockFactory.new_lock(), "RoutedEndpoint::starting", None);
    Self { head_mailbox, buffer_until_idle, router, dead_letters, resizable: None, starting }
  }

  /// Returns this endpoint for a pool resized by `resizer`.
  ///
  /// Mirrors a `ResizablePoolCell` in place of a `RoutedActorCell`.
  #[must_use]
  pub(crate) fn with_resizer(mut self, resizer: Arc<dyn Resizer>) -> Self {
    self.resizable = Some(ResizablePool::new(resizer));
    self
  }

  /// Returns the resize state, for a pool with a resizer.
  pub(crate) fn resizable(&self) -> Option<&ResizablePool> {
    self.resizable.as_ref()
  }

  /// Returns the mailbox of the router head actor.
  pub(crate) fn head_mailbox(&self) -> &Arc<Mailbox<ActorCell>> {
    &self.head_mailbox
  }

  /// Returns a snapshot of the router's current routees. It may be the last owner of those that the
  /// router gives up meanwhile (#4224).
  pub(crate) fn routees(&self) -> DropOneByOne<Vec<Routee>> {
    DropOneByOne(self.current().routees().to_vec())
  }

  /// Replaces the router's routees with `routees`.
  pub(crate) fn set_routees(&self, routees: Vec<Routee>) {
    let replaced = self.router.with(|router| {
      let updated = router.with_routees(routees);
      mem::replace(router, Arc::new(updated))
    });
    drop(replaced);
  }

  /// Appends `routee` to the router without deduplication.
  pub(crate) fn add_routee(&self, routee: Routee) {
    let replaced = self.router.with(|router| {
      let updated = router.add_routee(routee);
      mem::replace(router, Arc::new(updated))
    });
    drop(replaced);
  }

  /// Appends all `routees` to the router without deduplication.
  pub(crate) fn add_routees(&self, routees: Vec<Routee>) {
    let replaced = self.router.with(|router| {
      let mut combined = router.routees().to_vec();
      combined.extend(routees);
      let updated = router.with_routees(combined);
      mem::replace(router, Arc::new(updated))
    });
    drop(replaced);
  }

  /// Removes all entries equal to `routee` from the router and returns whether
  /// no routees remain.
  pub(crate) fn remove_routee(&self, routee: &Routee) -> bool {
    let (replaced, empty) = self.router.with(|router| {
      let updated = router.remove_routee(routee);
      let empty = updated.routees().is_empty();
      (mem::replace(router, Arc::new(updated)), empty)
    });
    drop(replaced);
    empty
  }

  /// Removes every entry equal to one of `abandon` from the router.
  ///
  /// Mirrors the router update of `RoutedActorCell.removeRoutees`
  /// (`filterNot` for each routee removed).
  pub(crate) fn remove_routees(&self, abandon: &[Routee]) {
    let replaced = self.router.with(|router| {
      let kept = router.routees().iter().filter(|routee| !abandon.contains(routee)).cloned().collect();
      let updated = router.with_routees(kept);
      mem::replace(router, Arc::new(updated))
    });
    drop(replaced);
  }

  /// Returns the routees a pool gives up when its size changes by a
  /// negative `change`: the last ones, all of them when `change` is larger
  /// than the pool.
  ///
  /// Mirrors `currentRoutees.drop(currentRoutees.length + change)`.
  pub(crate) fn abandoned(current: &[Routee], change: i32) -> &[Routee] {
    let kept = i64::try_from(current.len()).unwrap_or(i64::MAX).saturating_add(i64::from(change));
    let start = usize::try_from(kept).unwrap_or(0).min(current.len());
    &current[start..]
  }

  /// Returns the router as it is now.
  fn current(&self) -> Arc<Router> {
    self.router.with(|router| Arc::clone(router))
  }

  /// Holds what a router is sent while it starts, whatever its kind, as the
  /// `UnstartedCell` queues every message (`RepointableActorRef.scala:267-290`).
  /// A running router sends management messages to the head and routes normal
  /// messages directly after releasing the router lock.
  ///
  /// An error of the pool's resizer is raised in the sender, which the
  /// original's exception from `ResizablePoolCell.sendMessage` reaches too.
  ///
  /// The message stays in its [`UserValue`] until a queue or a routee gets it. When code of the
  /// user fails on the way, the message goes while that failure unwinds, and its own drop may
  /// panic as well (#4178).
  pub(crate) fn send_message(&self, recipient: &ActorRef, message: Message, sender: ActorRef) {
    let message = UserValue::new(message);
    let unheld =
      if self.is_starting() { self.hold_while_starting(recipient, message, sender) } else { Some((message, sender)) };
    let Some((message, sender)) = unheld else {
      return;
    };
    if let Err(error) = self.send_started(recipient, message, sender) {
      resume_panic(Box::new(error));
    }
  }

  /// Holds a message of a router that starts, as one step that the start cannot begin to
  /// [hand on](Self::started) in. Returns the message when the router has started by then. A
  /// sender that waits too long for the start loses it to the dead letters
  /// (`RepointableActorRef.scala:267-290`).
  #[cold]
  fn hold_while_starting(
    &self,
    recipient: &ActorRef,
    message: UserValue<Message>,
    sender: ActorRef,
  ) -> Option<(UserValue<Message>, ActorRef)> {
    let hold = |(message, sender): (UserValue<Message>, ActorRef)| {
      self.starting.with(|starting| match starting {
        | Some(held) => {
          held.hold(message.into_inner(), sender);
          None
        },
        | None => Some((message, sender)),
      })
    };
    self.head_mailbox.within_start_lock((message, sender), hold).unwrap_or_else(|(message, sender)| {
      let envelope = Envelope::without_recipient(message.into_inner(), sender);
      let envelope = self.head_mailbox.addressed(envelope, recipient);
      self.head_mailbox.route_refused_all(Refused::TimedOut(envelope), recipient);
      None
    })
  }

  /// Sends a system message to `head`, the mailbox of the head. While the router starts, its
  /// run is left to the start, in one step that the start cannot begin to
  /// [hand on](Self::started) in. So the sender waits for the end of a hand-on, however long
  /// that takes, and then asks for the run itself (`RepointableActorRef.scala:292-304`).
  ///
  /// # Errors
  ///
  /// Hands the message back when the mailbox is closed.
  pub(crate) fn system_send(
    &self,
    head: &Arc<Mailbox<ActorCell>>,
    message: SystemMessage,
  ) -> Result<Option<SecondRefusal>, SystemMessage> {
    if !self.is_starting() {
      return Mailbox::system_send(head, message);
    }
    let is_left = {
      let _entered = head.enter_start_lock();
      head.system_put(message)? || self.leaves_system_send_to_start()
    };
    Ok(if is_left { None } else { Mailbox::dispatch_system(head) })
  }

  /// Leaves the run for a system message to the start of the router, when that is still to
  /// come although the head has started already, and returns whether it did.
  fn leaves_system_send_to_start(&self) -> bool {
    self.starting.with(|starting| starting.as_mut().map(HeldMessages::leave_system_send)).is_some()
  }

  fn is_starting(&self) -> bool {
    self.starting.with(|starting| starting.is_some())
  }

  /// Returns how many messages the router holds while it starts.
  pub(crate) fn held_count(&self) -> usize {
    self.starting.with(|starting| starting.as_ref().map_or(0, HeldMessages::len))
  }

  /// Holds the messages sent from now until [`started`](Self::started): of a router that its
  /// parent starts later from the moment its reference exists, and of any other one while it
  /// makes the queue of its head, starts its routees and runs its initial resize.
  ///
  /// Mirrors the `UnstartedCell` that queues what is sent to a router until
  /// `RoutedActorCell.start` has returned, `preSuperStart` included, and
  /// `replaceWith` hands the queue to the started cell
  /// (`RepointableActorRef.scala:95-133`). A router that holds already goes on.
  pub(crate) fn hold_until_started(&self, pool: &ActorRef) {
    let mut held = Some(HeldMessages::new(pool.clone()));
    self.starting.with(|starting| {
      if starting.is_none() {
        *starting = held.take();
      }
    });
    drop(held);
  }

  /// Sends on, in their order, the messages held since
  /// [`hold_until_started`](Self::hold_until_started), and stops holding.
  /// Other contexts that send meanwhile wait for the end of it, and then route
  /// their message themselves (#3969). What is sent on this thread meanwhile is
  /// held and sent after the others. An error of the pool's resizer ends the
  /// sending, and the pool must then [abandon holding](Self::abandon_holding).
  ///
  /// The runs of the system messages that wait go ahead of each message, as `replaceWith` empties
  /// `sysmsgQueue` at first and again behind every single message (`RepointableActorRef.scala:224-250`).
  pub(crate) fn started(&self) -> Result<(), ActorError> {
    if !self.is_starting() {
      return Ok(());
    }
    let _senders_wait = self.head_mailbox.enter_start_lock();
    loop {
      let (next, finished) = self.starting.with(|starting| {
        let next = starting.as_mut().and_then(HeldMessages::take_next);
        let finished = if next.is_none() { starting.take() } else { None };
        (next, finished)
      });
      drop(finished);
      match next {
        | Some((pool, HandOn::SystemSend)) => pool.hand_on_waiting(&self.head_mailbox),
        | Some((pool, HandOn::Message(message, sender))) => self.send_started(&pool, message, sender)?,
        | None => return Ok(()),
      }
    }
  }

  /// Ends the start of a router whose head has just started: opens its routing and sends on what
  /// is held, on this thread, which is the one of the parent (`RepointableActorRef.scala:129-131`,
  /// `:242-246`, `RoutedActorCell.scala:145-150`, #4034). An error of the pool's resizer ends that,
  /// and what is still held is lost. So does the panic of a log handler at the report of a send
  /// that failed, and `thrown`, one that came out of an earlier send of the same start, leaves
  /// nothing to send on (`RepointableActorRef.scala:224-250`, #3991).
  ///
  /// # Errors
  ///
  /// Returns what was thrown.
  pub(crate) fn finish_start(&self, thrown: Option<PanicPayload>) -> Result<(), PanicPayload> {
    self.head_mailbox.open_routing(&self.buffer_until_idle);
    self.hand_on_held(thrown)
  }

  /// Sends on what is held, and stops holding. A head whose queue factory threw is a plain cell
  /// that gets every message itself, starts and fails, and they die with it
  /// (`RepointableActorRef.scala:112-121`). What is thrown ends the sending, and what is still
  /// held is lost (`:241-249`), and nobody asks for the run of a system message behind it. So
  /// nothing is sent on behind `thrown`, which came out of an earlier send of the same start.
  ///
  /// # Errors
  ///
  /// Returns what was thrown, which the parent fails with.
  pub(crate) fn hand_on_held(&self, thrown: Option<PanicPayload>) -> Result<(), PanicPayload> {
    thrown.map_or_else(|| ActorError::catch(|| self.started()), Err).inspect_err(|_| drop(self.take_held()))
  }

  /// Gives what is held to the head that did not start, and stops holding. An
  /// unstarted head keeps the messages in its mailbox, and a closed one sends
  /// them to dead letters. The start has failed already, so what is thrown here stays inside.
  pub(crate) fn return_held_to_head(&self) {
    if let Err(failure) = self.hand_on_held(None) {
      drop(DropOneByOne(Some(failure)));
    }
  }

  /// Stops holding messages when the pool could not start, dropping any held
  /// messages outside the lock without calling the resizer. A system message is not lost.
  ///
  /// The start has failed already, so the panic of a log handler at the report of a failed run
  /// stays inside.
  pub(crate) fn abandon_holding(&self) {
    let held = self.starting.with(Option::take);
    if let Some(held) = held {
      for _ in 0..held.system_sends() {
        ignore_unwind(|| held.pool().hand_on_waiting(&self.head_mailbox));
      }
    }
  }

  /// Takes what is held out of a router that never starts, once its mailbox has closed, and
  /// stops holding. Whoever sends after that finds the closed mailbox.
  pub(crate) fn take_held(&self) -> DropOneByOne<Vec<Envelope>> {
    let held = self.starting.with(Option::take);
    let messages = held.map(HeldMessages::into_messages).unwrap_or_default();
    DropOneByOne(messages.into_iter().map(|(message, sender)| Envelope::without_recipient(message, sender)).collect())
  }

  /// Returns whether the head is a plain cell, because its queue factory threw. It gets every
  /// message itself then and routes none (`RepointableActorRef.scala:112-121`).
  fn is_head_plain(&self) -> bool {
    self.buffer_until_idle.load(Ordering::Acquire)
      && self.head_mailbox.unstarted_queue().is_some_and(|queue| queue.has_failed())
  }

  fn send_started(
    &self,
    recipient: &ActorRef,
    message: UserValue<Message>,
    sender: ActorRef,
  ) -> Result<(), ActorError> {
    // What is routed is verified where it arrives. The head's own cell verifies
    // only what it handles itself (`RoutedActorCell.scala:145-150`). Each send looks at the
    // message alone, so what an earlier router gave its head is routed like any other (#3738).
    let message = if Self::is_of_management_type(&message) {
      match recipient.verified(&self.head_mailbox, message.into_inner()) {
        | Some(message) if Self::is_of_management_type(&message) => message,
        | Some(message) => message.for_routing_head(),
        | None => return Ok(()),
      }
    } else {
      message.into_inner().without_routing_head()
    };
    let message = UserValue::new(message);
    let mut to_route = None;
    recipient.catch_send(&self.head_mailbox, || {
      let is_for_head = Self::is_management_message(&message) || self.is_head_plain();
      if is_for_head {
        self.head_mailbox.observer.dispatch(recipient);
      }
      let envelope = Envelope::without_recipient(message.into_inner(), sender);
      let envelope = self.head_mailbox.addressed(envelope, recipient);
      let result = if is_for_head {
        Mailbox::send(&self.head_mailbox, envelope).map(|refusal| (None, refusal))
      } else {
        Mailbox::send_for_routing(&self.head_mailbox, &self.buffer_until_idle, envelope)
      };
      match result {
        | Ok((None, refusal)) => return refusal,
        | Ok((routed, _)) => to_route = routed,
        | Err(refused) => self.head_mailbox.route_refused_all(refused, recipient),
      }
      None
    });
    // The routing runs outside the catch of the head, as the routees' cells
    // catch for themselves (`RoutedActorCell.scala`, `sendMessage`).
    if let Some(envelope) = to_route {
      let (message, sender) = envelope.into_message();
      // The resizer of the user may fail, and the message goes with that.
      let system = || recipient.system_tables();
      let message = UntakenMessage::new(message, &system);
      self.send_resize_if_time(recipient)?;
      message.give_to(|message| self.route_message(message, sender));
    }
    Ok(())
  }

  /// Sends `Resize` to the head, before the message that takes the counter
  /// is routed, when the pool's resizer says it is time and no resize is in
  /// progress.
  ///
  /// Mirrors `ResizablePoolCell.sendMessage` (`Resizer.scala:302-309`); the pool itself is the
  /// sender. So the head has the `Resize` by the time the routing logic of the user may fail for the
  /// message, also for one that the router held while it started (#3673). The resizer runs on the
  /// sender's thread, outside the router's lock.
  fn send_resize_if_time(&self, recipient: &ActorRef) -> Result<(), ActorError> {
    if !self.starts_resize()? {
      return Ok(());
    }
    recipient.catch_send(&self.head_mailbox, || {
      let resize = Envelope::without_recipient(Message::new(Resize), recipient.clone());
      self.head_mailbox.observer.dispatch(recipient);
      match Mailbox::send(&self.head_mailbox, self.head_mailbox.addressed(resize, recipient)) {
        | Ok(refusal) => refusal,
        | Err(refused) => {
          self.head_mailbox.route_refused_all(refused, recipient);
          None
        },
      }
    });
    Ok(())
  }

  /// Takes the resize counter of a normal message, and returns whether the pool
  /// must resize for it.
  fn starts_resize(&self) -> Result<bool, ActorError> {
    self.resizable.as_ref().map_or(Ok(false), ResizablePool::starts_resize)
  }

  /// Routes a normal message, including one that the router held while it started.
  ///
  /// The routees see the dead letters of the pool as the sender of a message
  /// without one, as `RoutedActorCell.sendMessage` routes `envelope.sender`
  /// (`RoutedActorCell.scala:145-150`).
  pub(crate) fn route_message(&self, message: Message, sender: ActorRef) {
    let sender = sender.or_dead_letters(|| self.dead_letters.clone());
    self.current().route(message, sender, &self.dead_letters);
  }
}
