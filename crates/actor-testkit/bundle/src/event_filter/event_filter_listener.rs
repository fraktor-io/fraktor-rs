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

//! Delivers each system's event stream to its test filter registry.

use std::mem;
use std::sync::{Arc, Mutex, Weak};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId};
use fraktor_actor_kernel::kernel::actor::logging::LogEvent;
use fraktor_actor_kernel::kernel::actor::{dead_letter::DeadLetter, Dropped, UnhandledMessage};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

use super::EventSinkRegistry;

/// Sets the spec's registry for events outside an intercept.
pub(crate) fn install_listener(system: &mut ActorSystem, registry: &Arc<EventSinkRegistry>) {
  if let Some(listener) = listener_for(system) {
    let mut bindings = listener.bindings.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let replaced = mem::replace(&mut bindings.installed, Arc::downgrade(registry));
    drop(bindings);
    drop(replaced);
  }
}

/// Routes stream events to the registry of an active intercept.
pub(crate) struct EventFilterListenerScope {
  listener: Arc<EventFilterListener>,
  id: usize,
}

impl EventFilterListenerScope {
  /// Uses this intercept's registry until the scope is dropped.
  pub(crate) fn enter(system: &mut ActorSystem, registry: &Arc<EventSinkRegistry>) -> Option<Self> {
    let listener = listener_for(system)?;
    let id = {
      let mut bindings = listener.bindings.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      let id = bindings.next_id;
      bindings.next_id += 1;
      bindings.scopes.push((id, Arc::downgrade(registry)));
      id
    };
    Some(Self { listener, id })
  }
}

impl Drop for EventFilterListenerScope {
  fn drop(&mut self) {
    let mut bindings = self.listener.bindings.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let removed = bindings.scopes.iter().position(|(id, _)| *id == self.id).map(|index| bindings.scopes.remove(index));
    drop(bindings);
    drop(removed);
  }
}

fn listener_for(system: &mut ActorSystem) -> Option<Arc<EventFilterListener>> {
  (!system.is_terminated())
    .then(|| system.register_extension(&EventFilterListenerId).expect("install the event filter listener"))
}

struct EventFilterListenerId;

struct EventFilterListener {
  bindings: Arc<Mutex<ListenerBindings>>,
}

#[derive(Default)]
struct ListenerBindings {
  installed: Weak<EventSinkRegistry>,
  scopes: Vec<(usize, Weak<EventSinkRegistry>)>,
  next_id: usize,
}

impl ListenerBindings {
  fn current(&self) -> Option<Arc<EventSinkRegistry>> {
    self.scopes.last().map_or(&self.installed, |(_, registry)| registry).upgrade()
  }
}

impl Extension for EventFilterListener {}

impl ExtensionId for EventFilterListenerId {
  type Ext = EventFilterListener;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<Self::Ext, ExtensionError> {
    let bindings = Arc::new(Mutex::new(ListenerBindings::default()));
    let target = Arc::downgrade(&bindings);
    let local_dead_letters = system.dead_letters();
    let system_uid = system.uid();
    let listener = system.function_ref("TestkitDeadLetterListener", move |_: Option<&ActorRef>, message: Message| {
      let Some(target) = target.upgrade() else { return };
      let registry = target.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).current();
      if let Some(registry) = registry {
        registry.receive_event(system_uid, &message, &local_dead_letters);
      }
    });
    let stream = system.event_stream();
    stream.subscribe(Some(listener.clone()), EventClass::of::<DeadLetter>());
    stream.subscribe(Some(listener.clone()), EventClass::of::<UnhandledMessage>());
    stream.subscribe(Some(listener.clone()), EventClass::of::<Dropped>());
    stream.subscribe(Some(listener), EventClass::of::<dyn LogEvent>());
    Ok(EventFilterListener { bindings })
  }
}
