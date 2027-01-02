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

//! The actor of a journal.

use alloc::{boxed::Box, vec::Vec};
use core::{future::ready, mem};

use crate::extension::termination_drain::CallDrainTracker;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    extension::ExtensionError,
    scheduler::{InlineTaskExecutor, TaskExecutor},
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, Props,
  },
  event::EventStream,
  message::Message,
  pattern::circuit_breaker::CircuitBreaker,
  serialization::SerializationExtension,
  sync::Arc,
  UserValue,
};
use fraktor_persistence_port::journal::JournalPort;

use super::{
  call::{complete_on, protected, unprotected},
  protocol::{
    DeleteMessagesFailure, DeleteMessagesSuccess, DeleteMessagesTo, ReplayBatchResponse, ReplayResponse, WriteMessages,
  },
  replay::{EventReader, Replays},
  resequencer::Resequencer,
  serialized_journal::SerializedJournal,
  write_request::{atomic_writes, prepare, results_of, Responses},
  AsyncWriteJournalError, EventJournal, JournalSettings,
};
use crate::{adapter::EventAdapters, extension::Persistence};

type ReceivePluginInternal =
  Box<dyn FnMut(&mut ActorContext<'_>, Message) -> Result<Option<Message>, ActorError> + Send>;

/// Runs a journal plugin as an actor of the system.
///
/// Mirrors the trait `AsyncWriteJournal` (`AsyncWriteJournal.scala`). The methods
/// that a Pekko journal implements are those of [`EventJournal`], and of
/// [`JournalPort`] for a journal that stores bytes. This actor calls them in its
/// turns, behind a circuit breaker, and the dispatcher of the actor runs what they
/// return.
pub struct AsyncWriteJournal {
  journal: Arc<dyn EventJournal>,
  receive_plugin_internal: ReceivePluginInternal,
  adapters: Arc<EventAdapters>,
  settings: JournalSettings,
  drain: CallDrainTracker,
  breaker: CircuitBreaker,
  resequencer: ActorRef,
  /// The place of the next response among all responses to writes.
  next_response: u64,
  replays: Replays,
  /// Where to tell which commands were handled, for tests.
  published_commands: Option<EventStream>,
}

impl AsyncWriteJournal {
  /// Returns the recipe of the actor for a journal that `create` makes, once for
  /// each start of the actor.
  ///
  /// Only the [`Persistence`] extension can start this actor, because that is
  /// where the actor finds its settings.
  pub fn props<J: JournalPort>(create: impl Fn() -> J + Send + Sync + 'static) -> Props {
    Self::props_with_plugin_internal(create, |_, _, message| Ok(Some(message)))
  }

  /// Returns the recipe of the actor for a journal created with access to the starting
  /// [`ActorContext`] (for example to look up actor-system extensions such as in-memory testkit
  /// storage or serialization, `PersistenceTestKitPlugin.scala:35-38`).
  pub fn props_with_context<J: JournalPort>(
    create: impl Fn(&mut ActorContext<'_>) -> Result<J, ExtensionError> + Send + Sync + 'static,
  ) -> Props {
    Self::props_with_storage(|| (), move |context, ()| create(context))
  }

  /// Returns the recipe of the actor for a journal whose storage is open before the actor starts.
  ///
  /// Each start calls `take` first and hands the result to `create`. A start that is refused before it
  /// makes the journal, because of its settings for example, drops the storage at once.
  pub fn props_with_storage<J: JournalPort, T>(
    take: impl Fn() -> T + Send + Sync + 'static,
    create: impl Fn(&mut ActorContext<'_>, T) -> Result<J, ExtensionError> + Send + Sync + 'static,
  ) -> Props {
    let (take, create) = (UserValue::new(take), UserValue::new(create));
    Props::with_context(move |context| {
      let storage = take();
      let started = Self::start_with_context(context, |ctx| {
        let journal = serialized(create(ctx, storage)?, ctx)?;
        let receive: ReceivePluginInternal = Box::new(|_, message| Ok(Some(message)));
        Ok((journal as Arc<dyn EventJournal>, receive))
      });
      StartedJournal(started.map_err(Some))
    })
  }

  /// Returns the recipe of an actor that hands other messages to `receive`, as
  /// `receivePluginInternal` does.
  ///
  /// `receive` returns a message that it does not know. A failure restarts the
  /// actor, and with it the journal.
  pub fn props_with_plugin_internal<J: JournalPort>(
    create: impl Fn() -> J + Send + Sync + 'static,
    receive: impl Fn(&J, &mut ActorContext<'_>, Message) -> Result<Option<Message>, ActorError> + Send + Sync + 'static,
  ) -> Props {
    // The actor shares `receive`, so the guard goes with the last owner.
    let (create, receive) = (UserValue::new(create), Arc::new(UserValue::new(receive)));
    Props::with_context(move |context| {
      let started = Self::start_with_context(context, |ctx| {
        let journal = serialized(create(), ctx)?;
        let (receive, internal) = (Arc::clone(&receive), Arc::clone(&journal));
        let receive: ReceivePluginInternal =
          Box::new(move |context, message| receive(internal.plugin(), context, message));
        Ok((journal as Arc<dyn EventJournal>, receive))
      });
      StartedJournal(started.map_err(Some))
    })
  }

  /// Returns the recipe of the actor for a journal that takes the events as objects.
  /// Nothing serializes them on the way, so an event needs no serializer unless the
  /// journal asks for one.
  ///
  /// `create` makes the journal once for each start of the actor, and `receive` gets
  /// the other messages as in [`props_with_plugin_internal`](Self::props_with_plugin_internal).
  pub fn props_for_events<J: EventJournal>(
    create: impl Fn(&mut ActorContext<'_>) -> Result<J, ExtensionError> + Send + Sync + 'static,
    receive: impl Fn(&J, &mut ActorContext<'_>, Message) -> Result<Option<Message>, ActorError> + Send + Sync + 'static,
  ) -> Props {
    // The actor shares `receive`, so the guard goes with the last owner.
    let (create, receive) = (UserValue::new(create), Arc::new(UserValue::new(receive)));
    Props::with_context(move |context| {
      let started = Self::start_with_context(context, |ctx| {
        let journal = Arc::new(create(ctx)?);
        let (receive, internal) = (Arc::clone(&receive), Arc::clone(&journal));
        let receive: ReceivePluginInternal = Box::new(move |context, message| receive(&internal, context, message));
        Ok((journal as Arc<dyn EventJournal>, receive))
      });
      StartedJournal(started.map_err(Some))
    })
  }

  /// Does what the constructor of a Pekko journal does, in the same order
  /// (`WriteJournalBase.scala:24-25`, `AsyncWriteJournal.scala:42-68`).
  fn start_with_context(
    context: &mut ActorContext<'_>,
    create: impl FnOnce(&mut ActorContext<'_>) -> Result<(Arc<dyn EventJournal>, ReceivePluginInternal), ExtensionError>,
  ) -> Result<Self, ActorError> {
    let system = context.system();
    let persistence = Persistence::get(&system)?;
    let (plugin, _, drain) = persistence.plugin_of(&context.self_ref())?;
    let settings = plugin.settings().journal().clone();
    let clock = system
      .monotonic_clock()
      .ok_or_else(|| ExtensionError::new("MissingMonotonicClock", "a journal needs a clock for its circuit breaker"))?;
    let parasitic: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
    let breaker = CircuitBreaker::new(context.scheduler(), parasitic, settings.circuit_breaker(), clock);
    let resequencer = context.actor_of_anonymous(Props::new(Resequencer::new));
    let published_commands = if persistence.publishes_plugin_commands() { context.event_stream() } else { None };
    if settings.replay_batch_size() == 0 {
      return Err(AsyncWriteJournalError::ZeroReplayBatchSize.into());
    }
    system.register_dead_letter_suppression::<ReplayResponse>();
    system.register_dead_letter_suppression::<ReplayBatchResponse>();
    let (journal, receive_plugin_internal) = create(context)?;
    let adapters = plugin.adapters();
    let reader = EventReader::new(Arc::clone(&journal), Arc::clone(&adapters));
    let replays =
      Replays::new(context, drain.clone(), reader, breaker.clone(), settings.clone(), published_commands.clone());
    Ok(Self {
      journal,
      receive_plugin_internal,
      adapters,
      settings,
      breaker,
      resequencer,
      next_response: 1,
      drain,
      replays,
      published_commands,
    })
  }

  /// Writes the events of a request and answers it on the dispatcher
  /// (`AsyncWriteJournal.scala:238-326`). The responses do not go through the
  /// mailbox of this actor.
  fn write(&mut self, context: &ActorContext<'_>, request: Message) {
    let Some(write) = request.downcast_ref::<WriteMessages>() else {
      return;
    };
    let Some(guard) = self.drain.accept() else { return };
    let responses = Responses {
      journal: context.self_ref(),
      resequencer: self.settings.write_response_global_order().then(|| self.resequencer.clone()),
      first_number: self.next_response,
    };
    self.next_response += 1 + write.messages.iter().map(|message| message.size() as u64).sum::<u64>();
    let dispatcher = context.dispatcher();
    let bypass = write.bypass_circuit_breaker;
    let prepared = prepare(&write.messages, &self.adapters);
    // Most plugins cannot write nothing. A failed adapter rejects every write.
    let decided = match &prepared {
      | Ok(writes) if writes.is_empty() => Some(Vec::new()),
      | Ok(_) => None,
      | Err(cause) => Some(atomic_writes(&write.messages).map(|_| Err(cause.clone())).collect()),
    };
    let respond = move |results| {
      if let Some(write) = request.downcast_ref::<WriteMessages>() {
        responses.send(write, results);
      }
    };
    if let Some(results) = decided {
      return complete_on(dispatcher, ready(Ok(results)), respond);
    }
    let writes = prepared.unwrap_or_default();
    let (journal, write_count) = (Arc::clone(&self.journal), writes.len());
    let call = async move { journal.write_messages(writes).await };
    // The circuit breaker counts a plugin with a wrong number of results as a success, as in Pekko.
    let respond = move |results: Result<_, _>| respond(results.and_then(|results| results_of(write_count, results)));
    if bypass {
      let limit = self.settings.circuit_breaker().call_timeout();
      let call = unprotected(guard, limit, context.scheduler(), Arc::clone(&dispatcher), call);
      complete_on(dispatcher, call, respond);
    } else {
      complete_on(Arc::clone(&dispatcher), protected(guard, &self.breaker, dispatcher, call), respond);
    }
  }

  /// Deletes events and answers on the dispatcher (`AsyncWriteJournal.scala:424-441`).
  fn delete(&self, context: &ActorContext<'_>, request: &DeleteMessagesTo) {
    let Some(guard) = self.drain.accept() else { return };
    let dispatcher: Arc<dyn TaskExecutor> = context.dispatcher();
    let (journal, persistence_id) = (Arc::clone(&self.journal), request.persistence_id.clone());
    let to_sequence_nr = request.to_sequence_nr;
    let call = async move { journal.delete_messages_to(&persistence_id, to_sequence_nr).await };
    let call = protected(guard, &self.breaker, Arc::clone(&dispatcher), call);
    let (request, sender, stream) = (request.clone(), context.self_ref(), self.published_commands.clone());
    complete_on(dispatcher, call, move |deleted| {
      match deleted {
        | Ok(()) => request.persistent_actor.tell(DeleteMessagesSuccess { to_sequence_nr }, sender),
        | Err(cause) => request.persistent_actor.tell(DeleteMessagesFailure { cause, to_sequence_nr }, sender),
      }
      if let Some(stream) = stream {
        stream.publish(request);
      }
    });
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<WriteMessages>() {
      self.write(context, message);
    } else if let Some(request) = message.downcast_ref::<DeleteMessagesTo>() {
      self.delete(context, request);
    } else if !self.replays.receive(context, &message)? {
      if let Some(unknown) = (self.receive_plugin_internal)(context, message)? {
        context.unhandled(unknown);
      }
    }
    Ok(())
  }
}

fn serialized<J: JournalPort>(
  journal: J,
  context: &ActorContext<'_>,
) -> Result<Arc<SerializedJournal<J>>, ExtensionError> {
  let serialization = context.system().extension(&SerializationExtension)?;
  Ok(Arc::new(SerializedJournal::new(journal, serialization)))
}

/// A journal, or why it could not start. The end of the actor leaves neither.
struct StartedJournal(Result<AsyncWriteJournal, Option<ActorError>>);

impl StartedJournal {
  fn end_replays(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.0.as_mut().map_or(Ok(()), |journal| {
      journal.replays.stop();
      journal.replays.stop_listening(context)
    })
  }
}

impl Actor for StartedJournal {
  /// Does what the default does, but keeps the plugin until the next incarnation has its own. A plugin
  /// that shares its storage between them would lose it otherwise.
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
    self.end_replays(context)
  }

  /// Drops the plugin, also when a step before that fails. The parent and the watchers learn of the end
  /// after this hook, and the cell keeps the actor for longer. Pekko's journals close their storage here
  /// too (`LeveldbStore.scala:216-219`, `FaultHandling.scala:254-266`).
  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let mut ended = Self(mem::replace(&mut self.0, Err(None)));
    context.unstash_all();
    ended.end_replays(context)
  }

  /// Fails the start as an exception in the constructor of a Pekko journal does.
  fn pre_start(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    match &mut self.0 {
      | Ok(_) => Ok(()),
      | Err(failure) => failure.take().map_or(Ok(()), Err),
    }
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match &mut self.0 {
      | Ok(journal) => journal.receive(context, message),
      | Err(_) => Ok(()),
    }
  }
}
