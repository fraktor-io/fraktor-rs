// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The listener the logging test kit subscribes to the event stream of a
//! system.

use std::sync::{
  atomic::{AtomicU64, Ordering},
  Arc, Mutex, MutexGuard, PoisonError,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    logging::{Debug, Error, Info, Warning},
  },
  event::{EventClass, EventStream},
  message::Message,
};
use fraktor_actor_typed_kernel::logging::TraceLogEvent;

use crate::logging_test_kit::{armed_filter::ArmedFilter, listener_state::ListenerState};

/// The listener of every system that has a filter armed.
///
/// Mirrors the `TestAppender` Pekko adds to a Logback logger once and keeps:
/// the port subscribes one listener to a system's event stream while any
/// `expect` on that system runs, and removes it when the last one ends.
static LISTENERS: Mutex<Vec<Arc<LogListener>>> = Mutex::new(Vec::new());

/// The number that keeps the names of the listeners apart.
static NEXT_LISTENER: AtomicU64 = AtomicU64::new(0);

/// The listener the logging test kit subscribes to the log events of one
/// system.
pub(crate) struct LogListener {
  system_key: usize,
  system: WeakActorSystem,
  event_stream: EventStream,
  listener: ActorRef,
  state: Arc<ListenerState>,
}

impl LogListener {
  fn listeners() -> MutexGuard<'static, Vec<Arc<LogListener>>> {
    LISTENERS.lock().unwrap_or_else(PoisonError::into_inner)
  }

  /// Names `system` while it lives: the address of its scheduler, which the
  /// system owns alone.
  fn system_key(system: &ActorSystem) -> usize {
    Arc::as_ptr(&system.scheduler()).cast::<()>().addr()
  }

  /// Arms `filter` on the listener of `system`, starting the listener when
  /// the system has none, and returns the listener.
  pub(crate) fn arm(system: &ActorSystem, filter: Arc<ArmedFilter>) -> Arc<Self> {
    let key = Self::system_key(system);
    {
      let listeners = Self::listeners();
      if let Some(listener) = listeners.iter().find(|listener| listener.system_key == key) {
        listener.state.add(filter);
        return Arc::clone(listener);
      }
    }
    // The listener starts outside the lock, as starting it borrows the
    // system; another `expect` on the same system may start one meanwhile.
    let started = Arc::new(Self::start(system, key));
    let existing = {
      let mut listeners = Self::listeners();
      let existing = listeners.iter().find(|listener| listener.system_key == key).cloned();
      let chosen = existing.clone().unwrap_or_else(|| {
        listeners.push(Arc::clone(&started));
        Arc::clone(&started)
      });
      chosen.state.add(filter);
      existing
    };
    match existing {
      | Some(existing) => {
        started.stop();
        existing
      },
      | None => started,
    }
  }

  fn start(system: &ActorSystem, system_key: usize) -> Self {
    let weak = system.downgrade();
    let state = Arc::new(ListenerState::new());
    let receiving = Arc::clone(&state);
    let name = format!("LoggingTestKit-{}", NEXT_LISTENER.fetch_add(1, Ordering::Relaxed));
    let listener = weak.function_ref(&name, move |_: Option<&ActorRef>, message: Message| receiving.receive(&message));
    let event_stream = system.event_stream();
    for class in [
      EventClass::of::<Error>(),
      EventClass::of::<Warning>(),
      EventClass::of::<Info>(),
      EventClass::of::<Debug>(),
      EventClass::of::<TraceLogEvent>(),
    ] {
      event_stream.subscribe(Some(listener.clone()), class);
    }
    Self { system_key, system: weak, event_stream, listener, state }
  }

  /// Disarms `filter`, and stops the listener when it was the last.
  pub(crate) fn disarm(self: &Arc<Self>, filter: &Arc<ArmedFilter>) {
    let (removed_filter, removed_listener) = {
      let mut listeners = Self::listeners();
      let (removed_filter, empty) = self.state.remove(filter);
      let removed_listener = if empty {
        listeners.iter().position(|listener| Arc::ptr_eq(listener, self)).map(|position| listeners.remove(position))
      } else {
        None
      };
      (removed_filter, removed_listener)
    };
    // Both are dropped with no lock held: a predicate may log or start
    // another `expect` when it is dropped.
    drop(removed_filter);
    if let Some(removed) = removed_listener {
      removed.stop();
    }
  }

  fn stop(&self) {
    self.event_stream.unsubscribe_all(Some(self.listener.clone()));
    self.system.stop(&self.listener);
  }
}
