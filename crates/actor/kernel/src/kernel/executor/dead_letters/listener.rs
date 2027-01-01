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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The dead letter listener below `/system`, and its start and removal for [`SharedTables`].

#[cfg(test)]
#[path = "listener_test.rs"]
mod tests;

use alloc::format;
use alloc::string::String;
use core::time::Duration;

use fraktor_actor_domain::actor::dead_letter::DeadLetterShutdownPolicy;
use fraktor_actor_port::Clock;

use super::super::{
  children::ReservedName,
  executor_value::SharedTables,
  spawn::{NewActor, SpawnOrigin},
  ShardBoundary,
};
use crate::kernel::{
  actor::{
    actor_ref::{ActorRef, ActorRefKind},
    dead_letter::{AnyDeadLetter, DeadLetterSettings, DeadLettersShared},
    dispatch_settings::{CapacityLimit, MailboxKind},
    error::ActorCreationError,
    logging::EventSink,
    supervision::{ActorError, FailureCause, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  event::{self, DeadLetterListener, DeadLetterShutdownRun, EventStreamBusWeak},
  message::Message,
  sync::{Arc, LockCell},
};

/// The dead letter listener as the system actor Pekko starts below
/// `/system`.
///
/// It owns the counting state machine and the stream and sink it
/// publishes to. Running it as a mailbox actor is what keeps the
/// `Unlimited` log from cycling: a `DeadLetter` for a stopped `Info`
/// subscriber that its publication produces is only enqueued here, so
/// the sender's step returns and the unsubscriber gets its turn before
/// the next batch runs (Pekko `DeadLetterListener.scala:34-108`,
/// `Mailbox.scala:262-294`).
struct DeadLetterListenerActor {
  listener: DeadLetterListener,
  shared: Arc<DeadLettersShared>,
  clock: Option<Arc<dyn Clock>>,
  boundary: Arc<dyn ShardBoundary>,
  bus: Option<EventStreamBusWeak>,
  sink: Arc<LockCell<Option<Arc<dyn EventSink>>>>,
  shutdown: DeadLetterShutdownRun,
}

impl DeadLetterListenerActor {
  /// Returns the time the state machine counts against: the installed
  /// clock when there is one, otherwise the boundary's monotonic time.
  fn now(&self) -> Duration {
    match self.clock.as_ref() {
      | Some(clock) => clock.monotonic(),
      | None => self.boundary.monotonic_time().unwrap_or(Duration::ZERO),
    }
  }
}

impl Actor for DeadLetterListenerActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(event) = AnyDeadLetter::from_message(&message) else {
      return Ok(());
    };
    let now = self.now();
    let shared = self.shared.clone();
    let shutdown = &mut self.shutdown;
    let text = self.listener.on_event(&event, now, &|candidate: &Message| shared.is_suppressed(candidate), &mut || {
      shutdown.terminates(|| context.system())
    });
    if let Some(text) = text {
      let info = event::dead_letter_info(&event, &text);
      if let Some(bus) = self.bus.as_ref() {
        bus.publish(info.clone());
      }
      let current = self.sink.with(|sink| sink.clone());
      if let Some(current) = current {
        current.publish(&info);
      }
    }
    if self.listener.is_stopped() {
      // Pekko's listener calls `context.stop(self)` when the limit stopped
      // the machine (`DeadLetterListener.scala:104`).
      let me = context.self_ref();
      context.stop(&me);
    }
    Ok(())
  }

  /// Restart must not run the default `post_stop`, which would unsubscribe
  /// the listener, so both restart hooks are empty as in Pekko
  /// (`DeadLetterListener.scala:62-67`).
  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    Ok(())
  }

  /// Mirrors `DeadLetterListener.postStop`, which unsubscribes itself
  /// (`DeadLetterListener.scala:69-70`).
  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(bus) = self.bus.as_ref().and_then(|bus| bus.upgrade()) {
      bus.unsubscribe_all(&context.self_ref());
    }
    Ok(())
  }
}

impl SharedTables {
  /// Takes the running dead letter listener, if there is one, leaving
  /// none in its place.
  pub(crate) fn take_dead_letter_listener(&self) -> Option<ActorRef> {
    self.inner.with(|s| s.dead_letter_listener.take()).and_then(|listener| listener.upgrade())
  }

  /// Attaches the dead letter listener with `settings` to `/system`, which starts it, and
  /// returns its handle (`systemActorOf`, `ActorSystem.scala:941-942`, `:1099-1100`).
  ///
  /// # Errors
  ///
  /// Returns the refusal of `/system`, which takes no child once it has begun to stop.
  pub(crate) fn start_dead_letter_listener(
    &self,
    settings: DeadLetterSettings,
  ) -> Result<ActorRef, ActorCreationError> {
    let shared = self.dead_letters_shared.clone();
    let dead_letters = self.dead_letters.as_ref().clone();
    let clock = self.installed_clock();
    let bus = self.inner.with(|s| s.event_stream.as_ref().map(|stream| stream.downgrade()));
    let boundary = self.boundary.clone();
    let sink = self.event_sink.clone();
    let props = Props::new(move || DeadLetterListenerActor {
      listener: DeadLetterListener::new(settings, dead_letters.clone()),
      shared: shared.clone(),
      clock: clock.clone(),
      boundary: boundary.clone(),
      bus: bus.clone(),
      sink: sink.clone(),
      shutdown: DeadLetterShutdownRun::default(),
    });
    let parent = self.system_guardian.clone();
    let name = self.reserve_listener_name(&parent)?;
    let path = name.path().clone();
    let origin = SpawnOrigin::Attach;
    let capacities = (CapacityLimit::Unlimited, CapacityLimit::Unlimited);
    let mailbox = self.build_mailbox_for(
      capacities,
      MailboxKind::Unbounded,
      origin.is_deferred(),
      origin.is_deferred(),
      self.default_place(),
      false,
    );
    let self_ref = ActorRef::for_mailbox(self.spawn_actor_id(&path), path, Arc::clone(&mailbox.1))
      .with_kind(ActorRefKind::Child)
      .with_parent(&parent);
    let actor = NewActor::new(name, self_ref, ActorRefKind::Child, props, mailbox);
    // The strategy of `/system`, which every `systemActorOf` gets
    // (`ActorSystem.scala:1100`).
    let listener = self.install_actor(actor, Some(parent), SupervisorStrategy::default_strategy(), origin, true)?;
    let stops_first = DeadLetterShutdownPolicy::stops_listener_first(settings.log_during_shutdown());
    self.inner.with(|s| {
      s.dead_letter_listener_stops_first = stops_first;
      s.dead_letter_listener = Some(listener.downgrade());
    });
    Ok(listener)
  }

  /// Reserves the name of the next listener below `/system`. The first one is
  /// `deadLetterListener` (`ActorSystem.scala:1100`). One that replaces it cannot take
  /// that name, which its parent keeps until it has handled the end of the first
  /// (`dungeon/Children.scala:132-146`), so it gets a number, as each unsubscriber does
  /// (`EventStreamUnsubscriber.scala:88-90`).
  fn reserve_listener_name(&self, parent: &ActorRef) -> Result<ReservedName, ActorCreationError> {
    let started = self.inner.with(|s| {
      s.dead_letter_listeners += 1;
      s.dead_letter_listeners
    });
    let name = match started {
      | 1 => String::from("deadLetterListener"),
      | later => format!("deadLetterListener-{later}"),
    };
    self.reserve_child(parent, parent.path().with_child(&name))
  }
}
