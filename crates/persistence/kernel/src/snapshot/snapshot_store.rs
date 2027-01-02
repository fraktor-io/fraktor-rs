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

//! The actor of a snapshot store plugin (`SnapshotStore.scala:29-190`).

use alloc::boxed::Box;
use core::mem;

use fraktor_actor_kernel::kernel::{
  actor::{
    extension::ExtensionError,
    scheduler::{InlineTaskExecutor, TaskExecutor},
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, FunctionRef, Props,
  },
  event::EventStream,
  message::Message,
  pattern::circuit_breaker::CircuitBreaker,
  serialization::{Serialization, SerializationExtension, SerializerId, Serializers},
  sync::Arc,
  UserValue,
};
use fraktor_actor_port::execution_host;
use fraktor_persistence_port::{
  registry::ErasedSnapshotStore,
  snapshot::{SnapshotRecord, SnapshotSelection, SnapshotStorePort},
};

use super::protocol::{
  delete_many::{DeleteSnapshots, DeleteSnapshotsFailure, DeleteSnapshotsSuccess},
  DeleteSnapshot, DeleteSnapshotFailure, DeleteSnapshotSuccess, LoadSnapshot, LoadSnapshotFailed, LoadSnapshotResult,
  SaveSnapshot, SaveSnapshotFailure, SaveSnapshotSuccess, SelectedSnapshot, SnapshotMetadata,
};
use super::{failed_save::FailedSave, pending_cleanup_guards::PendingCleanupGuards};
use crate::{
  extension::{
    termination_drain::{AcceptedCallGuard, CallDrainTracker},
    Persistence,
  },
  journal::call::{complete_on, protected},
};

type ReceivePluginInternal =
  Box<dyn FnMut(&mut ActorContext<'_>, Message) -> Result<Option<Message>, ActorError> + Send>;

/// Runs a snapshot store plugin as an actor of the system (`SnapshotStore.scala:29-190`).
///
/// Calls the [`SnapshotStorePort`] methods behind a [`CircuitBreaker`] and pipes
/// save/delete outcomes back through `self` so plugin-internal handlers can observe them
/// before forwarding to the persistent actor.
pub struct SnapshotStore {
  store: Arc<dyn ErasedSnapshotStore>,
  receive_plugin_internal: ReceivePluginInternal,
  serialization: Arc<Serialization>,
  drain: CallDrainTracker,
  pending: Arc<PendingCleanupGuards>,
  refusal_listener: Option<FunctionRef>,
  breaker: CircuitBreaker,
  published_commands: Option<EventStream>,
}

impl SnapshotStore {
  /// Returns the recipe of the actor for a snapshot store that `create` makes, once for
  /// each start of the actor.
  ///
  /// Only the [`Persistence`] extension can start this actor, because that is where the
  /// actor finds its settings.
  pub fn props<S: SnapshotStorePort>(create: impl Fn() -> S + Send + Sync + 'static) -> Props {
    Self::props_with_plugin_internal(create, |_, _, message| Ok(Some(message)))
  }

  /// Returns the recipe of the actor for a snapshot store created with access to the starting
  /// [`ActorContext`] (`PersistenceTestKitSnapshotPlugin`,
  /// `PersistenceTestKitPlugin.scala:145-148`).
  pub fn props_with_context<S: SnapshotStorePort>(
    create: impl Fn(&mut ActorContext<'_>) -> Result<S, ExtensionError> + Send + Sync + 'static,
  ) -> Props {
    Self::props_with_storage(|| (), move |context, ()| create(context))
  }

  /// Returns the recipe of the actor for a snapshot store whose storage is open before the actor starts.
  ///
  /// Each start calls `take` first and hands the result to `create`. A start that is refused before it
  /// makes the snapshot store drops the storage at once.
  pub fn props_with_storage<S: SnapshotStorePort, T>(
    take: impl Fn() -> T + Send + Sync + 'static,
    create: impl Fn(&mut ActorContext<'_>, T) -> Result<S, ExtensionError> + Send + Sync + 'static,
  ) -> Props {
    let (take, create) = (UserValue::new(take), UserValue::new(create));
    Props::with_context(move |context| {
      let storage = take();
      let started = Self::start_with_context(context, |ctx| {
        let store = Arc::new(create(ctx, storage)?);
        let receive: ReceivePluginInternal = Box::new(|_, message| Ok(Some(message)));
        Ok((store as Arc<dyn ErasedSnapshotStore>, receive))
      });
      StartedSnapshotStore(started.map_err(Some))
    })
  }

  /// Returns the recipe of an actor that hands other messages (and internal snapshot
  /// responses) to `receive`, as `receivePluginInternal` does (`SnapshotStore.scala:43,131`).
  pub fn props_with_plugin_internal<S: SnapshotStorePort>(
    create: impl Fn() -> S + Send + Sync + 'static,
    receive: impl Fn(&S, &mut ActorContext<'_>, Message) -> Result<Option<Message>, ActorError> + Send + Sync + 'static,
  ) -> Props {
    // The actor shares `receive`, so the guard goes with the last owner.
    let (create, receive) = (UserValue::new(create), Arc::new(UserValue::new(receive)));
    Props::with_context(move |context| {
      let started = Self::start_with_context(context, |_| {
        let store = Arc::new(create());
        let (receive, internal) = (Arc::clone(&receive), Arc::clone(&store));
        let receive: ReceivePluginInternal = Box::new(move |context, message| receive(&internal, context, message));
        Ok((store as Arc<dyn ErasedSnapshotStore>, receive))
      });
      StartedSnapshotStore(started.map_err(Some))
    })
  }

  fn start_with_context(
    context: &mut ActorContext<'_>,
    create: impl FnOnce(
      &mut ActorContext<'_>,
    ) -> Result<(Arc<dyn ErasedSnapshotStore>, ReceivePluginInternal), ExtensionError>,
  ) -> Result<Self, ExtensionError> {
    let system = context.system();
    let persistence = Persistence::get(&system)?;
    let (plugin, slot, drain) = persistence.plugin_of(&context.self_ref())?;
    let settings = plugin.settings().snapshot_store();
    let clock = system.monotonic_clock().ok_or_else(|| {
      ExtensionError::new("MissingMonotonicClock", "a snapshot store needs a clock for its circuit breaker")
    })?;
    let parasitic: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
    let breaker = CircuitBreaker::new(context.scheduler(), parasitic, settings.circuit_breaker(), clock);
    let serialization = system.extension(&SerializationExtension)?;
    let published_commands = if persistence.publishes_plugin_commands() { context.event_stream() } else { None };
    let (store, receive_plugin_internal) = create(context)?;
    let pending = Arc::clone(slot.failed_saves());
    let refusal_listener = PendingCleanupGuards::watch_refusals(&pending, context);
    // The last incarnation may have stopped listening before it could repeat a refused token.
    pending.notify_again(&context.self_ref());
    Ok(Self {
      drain,
      pending,
      refusal_listener,
      store,
      receive_plugin_internal,
      serialization,
      breaker,
      published_commands,
    })
  }

  fn load(&self, context: &ActorContext<'_>, request: &LoadSnapshot) {
    let persistent_actor = context.sender();
    let self_ref = context.self_ref();
    if is_none_criteria(request.criteria) {
      persistent_actor.tell(LoadSnapshotResult { snapshot: None, to_sequence_nr: request.to_sequence_nr }, self_ref);
      return;
    }
    let Some(guard) = self.drain.accept() else { return };
    let dispatcher = context.dispatcher();
    let limited = SnapshotSelection {
      max_sequence_nr: request.criteria.max_sequence_nr.min(request.to_sequence_nr),
      ..request.criteria
    };
    let (store, serialization, persistence_id) =
      (Arc::clone(&self.store), Arc::clone(&self.serialization), request.persistence_id.clone());
    let to_sequence_nr = request.to_sequence_nr;
    let call = async move {
      let loaded = store.load_snapshot_erased(&persistence_id, limited).await?;
      match loaded {
        | None => Ok(None),
        | Some(record) => decode_snapshot(&record, &serialization).map(Some),
      }
    };
    let call = protected(guard, &self.breaker, Arc::clone(&dispatcher), call);
    complete_on(dispatcher, call, move |result| match result {
      | Ok(snapshot) => persistent_actor.tell(LoadSnapshotResult { snapshot, to_sequence_nr }, self_ref),
      | Err(cause) => persistent_actor.tell(LoadSnapshotFailed { cause }, self_ref),
    });
  }

  fn save(&self, context: &ActorContext<'_>, request: &SaveSnapshot) {
    let persistent_actor = context.sender();
    let self_ref = context.self_ref();
    let Some(guard) = self.drain.accept() else { return };
    let dispatcher = context.dispatcher();
    let timestamp_millis = u64::try_from(execution_host().wall_clock_millis().unwrap_or(0)).unwrap_or(0);
    let original_metadata = request.metadata.clone();
    let saved_metadata = SnapshotMetadata { timestamp_millis, ..original_metadata.clone() };
    let (store, serialization, payload) =
      (Arc::clone(&self.store), Arc::clone(&self.serialization), request.snapshot.clone());
    let record_metadata = saved_metadata.clone();
    let call = async move {
      let record = encode_snapshot(&record_metadata, &payload, &serialization)?;
      store.save_snapshot_erased(record).await?;
      Ok(())
    };
    let pending = Arc::clone(&self.pending);
    // A timeout can start cleanup while the save itself is still running.
    let call = protected(Arc::clone(&guard), &self.breaker, Arc::clone(&dispatcher), call);
    complete_on(dispatcher, call, move |result| match result {
      | Ok(()) => self_ref.tell(SaveSnapshotSuccess { metadata: saved_metadata }, persistent_actor),
      | Err(cause) => {
        let failure = SaveSnapshotFailure { metadata: original_metadata, cause };
        let token = pending.register(failure, persistent_actor.clone(), guard);
        self_ref.tell(token, persistent_actor);
      },
    });
  }

  fn delete_one(&self, context: &ActorContext<'_>, request: &DeleteSnapshot) {
    let persistent_actor = context.sender();
    let self_ref = context.self_ref();
    let Some(guard) = self.drain.accept() else { return };
    let dispatcher = context.dispatcher();
    let (store, metadata) = (Arc::clone(&self.store), request.metadata.clone());
    let timestamp = (metadata.timestamp_millis != 0).then_some(metadata.timestamp_millis);
    let (persistence_id, sequence_nr) = (metadata.persistence_id.clone(), metadata.sequence_nr);
    let call = async move {
      store.delete_snapshot_erased(&persistence_id, sequence_nr, timestamp).await?;
      Ok(())
    };
    let call = protected(guard, &self.breaker, Arc::clone(&dispatcher), call);
    let (published, command) = (self.published_commands.clone(), request.clone());
    complete_on(dispatcher, call, move |result| {
      match result {
        | Ok(()) => self_ref.tell(DeleteSnapshotSuccess { metadata }, persistent_actor),
        | Err(cause) => self_ref.tell(DeleteSnapshotFailure { metadata, cause }, persistent_actor),
      }
      if let Some(stream) = published {
        stream.publish(command);
      }
    });
  }

  fn delete_many(&self, context: &ActorContext<'_>, request: &DeleteSnapshots) {
    let persistent_actor = context.sender();
    let self_ref = context.self_ref();
    let Some(guard) = self.drain.accept() else { return };
    let dispatcher = context.dispatcher();
    let (store, persistence_id, criteria) = (Arc::clone(&self.store), request.persistence_id.clone(), request.criteria);
    let call = async move {
      store.delete_snapshots_erased(&persistence_id, criteria).await?;
      Ok(())
    };
    let call = protected(guard, &self.breaker, Arc::clone(&dispatcher), call);
    let (published, command) = (self.published_commands.clone(), request.clone());
    complete_on(dispatcher, call, move |result| {
      match result {
        | Ok(()) => self_ref.tell(DeleteSnapshotsSuccess { criteria }, persistent_actor),
        | Err(cause) => self_ref.tell(DeleteSnapshotsFailure { criteria, cause }, persistent_actor),
      }
      if let Some(stream) = published {
        stream.publish(command);
      }
    });
  }

  fn on_save_failure(
    &mut self,
    context: &mut ActorContext<'_>,
    failure: &SaveSnapshotFailure,
    guard: Arc<AcceptedCallGuard>,
  ) -> Result<(), ActorError> {
    let persistent_actor = context.sender();
    let self_ref = context.self_ref();
    let forwarded = Message::new(failure.clone());
    let plugin_result = (self.receive_plugin_internal)(context, forwarded.clone());
    if plugin_result.is_ok() {
      self.cleanup_failed_save(context, &failure.metadata, guard);
    }
    persistent_actor.tell(forwarded, self_ref);
    plugin_result.map(|_| ())
  }

  fn cleanup_failed_save(
    &self,
    context: &ActorContext<'_>,
    metadata: &SnapshotMetadata,
    guard: Arc<AcceptedCallGuard>,
  ) {
    let dispatcher = context.dispatcher();
    let (store, persistence_id, sequence_nr) =
      (Arc::clone(&self.store), metadata.persistence_id.clone(), metadata.sequence_nr);
    let call = async move {
      store.delete_snapshot_erased(&persistence_id, sequence_nr, None).await?;
      Ok(())
    };
    let call = protected(guard, &self.breaker, Arc::clone(&dispatcher), call);
    complete_on(dispatcher, call, |_| {});
  }

  fn forward_internal(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let persistent_actor = context.sender();
    let self_ref = context.self_ref();
    let forwarded = message.clone();
    let plugin_result = (self.receive_plugin_internal)(context, message);
    persistent_actor.tell(forwarded, self_ref);
    plugin_result.map(|_| ())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(request) = message.downcast_ref::<LoadSnapshot>() {
      self.load(context, request);
    } else if let Some(request) = message.downcast_ref::<SaveSnapshot>() {
      self.save(context, request);
    } else if let Some(request) = message.downcast_ref::<DeleteSnapshot>() {
      self.delete_one(context, request);
    } else if let Some(request) = message.downcast_ref::<DeleteSnapshots>() {
      self.delete_many(context, request);
    } else {
      self.receive_plugin_message(context, message)?;
    }
    Ok(())
  }

  fn receive_plugin_message(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<SaveSnapshotSuccess>()
      || message.is::<DeleteSnapshotSuccess>()
      || message.is::<DeleteSnapshotFailure>()
      || message.is::<DeleteSnapshotsSuccess>()
      || message.is::<DeleteSnapshotsFailure>()
    {
      self.forward_internal(context, message)?;
    } else if let Some(token) = message.downcast_ref::<FailedSave>() {
      if let Some((failure, guard)) = self.pending.claim(token) {
        self.on_save_failure(context, &failure, guard)?;
      }
    } else if let Some(failure) = message.downcast_ref::<SaveSnapshotFailure>() {
      // A failure sent directly to the store has no preceding local save.
      if let Some(guard) = self.drain.accept() {
        self.on_save_failure(context, failure, guard)?;
      }
    } else if let Some(unknown) = (self.receive_plugin_internal)(context, message)? {
      context.unhandled(unknown);
    }
    Ok(())
  }
}

fn is_none_criteria(criteria: SnapshotSelection) -> bool {
  criteria == SnapshotSelection::none()
    || (criteria.max_sequence_nr == 0
      && criteria.max_timestamp_millis == 0
      && criteria.min_sequence_nr == 0
      && criteria.min_timestamp_millis == 0)
}

fn encode_snapshot(
  metadata: &SnapshotMetadata,
  payload: &Message,
  serialization: &Serialization,
) -> Result<SnapshotRecord, ActorError> {
  let serializer = serialization.find_serializer_for(payload)?;
  let bytes = serializer.to_binary(payload)?;
  let manifest = Serializers::manifest_for(serializer.as_ref(), payload, serialization.types())?.into_owned();
  Ok(SnapshotRecord {
    persistence_id: metadata.persistence_id.clone(),
    sequence_nr: metadata.sequence_nr,
    timestamp_millis: metadata.timestamp_millis,
    payload: bytes,
    serializer_id: serializer.identifier().value(),
    manifest,
  })
}

fn decode_snapshot(record: &SnapshotRecord, serialization: &Serialization) -> Result<SelectedSnapshot, ActorError> {
  let snapshot =
    serialization.deserialize(&record.payload, SerializerId::new(record.serializer_id), &record.manifest)?;
  Ok(SelectedSnapshot {
    metadata: SnapshotMetadata {
      persistence_id: record.persistence_id.clone(),
      sequence_nr: record.sequence_nr,
      timestamp_millis: record.timestamp_millis,
    },
    snapshot,
  })
}

/// A snapshot store, or why it could not start. The end of the actor leaves neither.
struct StartedSnapshotStore(Result<SnapshotStore, Option<ExtensionError>>);

impl StartedSnapshotStore {
  fn stop_listening(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(listener) = self.0.as_mut().ok().and_then(|store| store.refusal_listener.take()) {
      if let Some(stream) = context.event_stream() {
        stream.unsubscribe_all(Some(listener.as_actor_ref()));
      }
      context.remove_function_ref(&listener)?;
    }
    Ok(())
  }
}

impl Actor for StartedSnapshotStore {
  /// Does what the default does, without `post_stop`. That one gives up the failed saves,
  /// which the next incarnation has to clean up and to report, and the plugin, whose storage
  /// the next incarnation may share.
  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _: &FailureCause,
    _: Option<&Message>,
  ) -> Result<(), ActorError> {
    context.unstash_all();
    for child in context.children() {
      context.unwatch(&child);
      context.stop(&child);
    }
    self.stop_listening(context)
  }

  /// Drops the plugin, also when a step before that fails. The parent and the watchers learn of the end
  /// after this hook, and the cell keeps the actor for longer (`FaultHandling.scala:254-266`).
  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let mut ended = Self(mem::replace(&mut self.0, Err(None)));
    context.unstash_all();
    if let Ok(store) = &ended.0 {
      store.pending.stop();
    }
    ended.stop_listening(context)
  }

  fn pre_start(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    match &mut self.0 {
      | Ok(_) => Ok(()),
      | Err(failure) => failure.take().map_or(Ok(()), |failure| Err(failure.into())),
    }
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match &mut self.0 {
      | Ok(store) => store.receive(context, message),
      | Err(_) => Ok(()),
    }
  }
}
