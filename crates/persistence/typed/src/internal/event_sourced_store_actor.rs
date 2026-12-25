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

//! The hidden child actor that recovers and writes the events of one aggregate.

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
  sync::Arc,
  vec::Vec,
};
use core::{convert::Infallible, mem};

use fraktor_actor_kernel::kernel::{
  actor::{
    logging::{LogClass, LogLevel, LogPublisher},
    supervision::ActorError,
  },
  serialization::{Serialization, SerializationExtension},
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorContextOps,
  behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal},
  context::{ActorContext, PipedFailure},
};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  lifecycle::{PersistenceCommand, PersistenceOutcome, PersistentActor},
  replay::{collect_replay, ReplayFailure},
  resolve_journal,
};
use fraktor_persistence_port::{
  journal::{JournalRecord, WriterUuid},
  PersistencePluginRegistry, PortFuture,
};
use spin::Mutex;

use crate::{
  internal::{failure_text, JournalCall, StoreAnswer, StoreMessage, StoreReply},
  EffectorError, EventSourcedEffectorConfig,
};

type Outcomes = Vec<PersistenceOutcome<Infallible>>;

struct StoreState<S, E> {
  actor: PersistentActor<Infallible>,
  /// The state folded so far, until recovery hands it to the aggregate.
  recovering: Option<S>,
  in_flight: Vec<E>,
  /// Absent while a journal call has the plugins.
  plugins: Option<Box<dyn PersistencePluginRegistry>>,
}

/// Runs the persistence kernel for one aggregate, with one journal call at a time.
pub(crate) struct EventSourcedStoreActor<S, E> {
  config: Arc<EventSourcedEffectorConfig<S, E>>,
  reply_to: ActorRef<StoreAnswer<S, E>>,
  serialization: Arc<Serialization>,
  /// Taken out for each message, so that no user code runs under the lock.
  state: Mutex<Option<StoreState<S, E>>>,
}

impl<S: Send + 'static, E: Send + 'static> EventSourcedStoreActor<S, E> {
  pub(crate) fn behavior(
    config: Arc<EventSourcedEffectorConfig<S, E>>,
    reply_to: ActorRef<StoreAnswer<S, E>>,
  ) -> Behavior<StoreMessage<E>> {
    Behaviors::try_setup(move |ctx: &mut dyn ActorContext<StoreMessage<E>>| {
      let (serialization, system_uid) = ctx
        .to_classic(|classic| {
          let system = classic.system();
          system.extension(&SerializationExtension).map(|serialization| (serialization, system.uid()))
        })
        .ok_or_else(|| ActorError::message("the event store needs a running actor system"))??;
      // Actor uids start again in each process. The system draws its uid at random.
      let writer = WriterUuid::new(format!("{}/{system_uid:016x}/{}", config.writer_id, ctx.self_ref().uid()))
        .ok_or_else(|| ActorError::message("the event store needs a writer"))?;
      let mut state = StoreState {
        actor: PersistentActor::new(config.persistence.clone(), writer),
        recovering: Some((config.initial_state)()),
        in_flight: Vec::new(),
        plugins: Some((config.plugins)()),
      };
      let store = Self { config: config.clone(), reply_to: reply_to.clone(), serialization, state: Mutex::new(None) };
      let (_, commands) = state.actor.start();
      store.run(ctx, &mut state, commands)?;
      *store.state.lock() = Some(state);
      Ok(Behavior::from_extensible(Arc::new(store)))
    })
  }

  fn handle(
    &self,
    ctx: &mut dyn ActorContext<StoreMessage<E>>,
    state: &mut StoreState<S, E>,
    message: StoreMessage<E>,
  ) -> Result<(), EffectorError> {
    let (outcomes, commands) = match message {
      | StoreMessage::Persist(events) => {
        let records = events.iter().map(|event| self.encode(event)).collect::<Result<Vec<_>, _>>()?;
        match state.actor.persist(records).map_err(EffectorError::PersistFailed)? {
          | Some(write) => {
            state.in_flight = events;
            (Vec::new(), [write].into())
          },
          | None => {
            self.reply(ctx, StoreReply::Persisted(Vec::new()));
            (Vec::new(), Vec::new())
          },
        }
      },
      | StoreMessage::HighestRead { plugins, session_id, result } => {
        state.plugins = Some(plugins);
        state.actor.on_highest_sequence_nr(session_id, result)
      },
      | StoreMessage::PageRead { plugins, session_id, batch_id, result } => {
        state.plugins = Some(plugins);
        let (outcomes, mut commands) = state.actor.on_replay_page(session_id, batch_id, result);
        let issues = state.actor.drain_replay_issues();
        if !issues.is_empty() {
          let _published = ctx.to_classic(|classic| {
            let source = classic.self_ref().path().to_string();
            if let Some(stream) = classic.system().event_stream() {
              let publisher = LogPublisher::new(&stream, &source, LogClass::new(0));
              for issue in &issues {
                let level = if issue.is_error { LogLevel::Error } else { LogLevel::Warning };
                publisher.log::<&str>(level, &issue.message, &[]);
              }
            }
          });
        }
        commands.extend(state.actor.ack_replay_batch(session_id, batch_id));
        (outcomes, commands)
      },
      | StoreMessage::Written { plugins, session_id, batch_id, result } => {
        state.plugins = Some(plugins);
        state.actor.on_write_result(session_id, batch_id, result)
      },
      | StoreMessage::CallPanicked(panic) => {
        return Err(EffectorError::StoreTerminated(format!("a journal call panicked: {}", failure_text(ctx, &panic))));
      },
    };
    self.report(ctx, state, outcomes)?;
    self.run(ctx, state, commands)
  }

  /// Folds recovered events, and tells the aggregate when recovery or a write has finished.
  fn report(
    &self,
    ctx: &mut dyn ActorContext<StoreMessage<E>>,
    state: &mut StoreState<S, E>,
    outcomes: Outcomes,
  ) -> Result<(), EffectorError> {
    let mut persisted = false;
    for outcome in outcomes {
      match outcome {
        | PersistenceOutcome::RecoveredEvent(record) => {
          let events = self.decode(&record)?;
          let folded = state.recovering.take();
          state.recovering =
            folded.map(|initial| events.iter().fold(initial, |folded, event| (self.config.apply_event)(folded, event)));
        },
        | PersistenceOutcome::RecoveryCompleted { .. } => {
          if let Some(recovered) = state.recovering.take() {
            self.reply(ctx, StoreReply::Recovered(recovered));
          }
        },
        | PersistenceOutcome::Persisted { .. } => persisted = true,
        | PersistenceOutcome::RecoveryFailed(cause) => return Err(EffectorError::RecoveryFailed(cause)),
        | PersistenceOutcome::PersistFailed { cause, .. } => return Err(EffectorError::PersistFailed(cause)),
        | PersistenceOutcome::PersistRejected { sequence_nr, reason } => {
          return Err(EffectorError::PersistRejected { sequence_nr, reason });
        },
        | _ => {},
      }
    }
    if persisted {
      self.reply(ctx, StoreReply::Persisted(mem::take(&mut state.in_flight)));
    }
    Ok(())
  }

  /// Starts the journal calls that the kernel asks for.
  fn run(
    &self,
    ctx: &mut dyn ActorContext<StoreMessage<E>>,
    state: &mut StoreState<S, E>,
    commands: Vec<PersistenceCommand>,
  ) -> Result<(), EffectorError> {
    for command in commands {
      let busy = || EffectorError::StoreTerminated("a journal call is still in flight".to_string());
      let plugins = state.plugins.take().ok_or_else(busy)?;
      let journal_id = self.config.persistence.journal_plugin_id.clone();
      match command {
        | PersistenceCommand::ReadHighestSequenceNr { session_id, persistence_id, from_sequence_nr, .. } => {
          let call = async move {
            let result = match resolve_journal(&*plugins, journal_id.as_ref()) {
              | Ok(journal) => journal.read_highest_sequence_nr_erased(&persistence_id, from_sequence_nr).await,
              | Err(error) => Err(error),
            };
            StoreMessage::HighestRead { plugins, session_id, result }
          };
          Self::pipe(ctx, call);
        },
        | PersistenceCommand::ReplayPage {
          session_id,
          batch_id,
          persistence_id,
          from_sequence_nr,
          to_sequence_nr,
          max,
        } => {
          let call = async move {
            let result = match resolve_journal(&*plugins, journal_id.as_ref()) {
              | Ok(journal) => collect_replay(journal, &persistence_id, from_sequence_nr, to_sequence_nr, max).await,
              | Err(cause) => Err(ReplayFailure { prefix: Vec::new(), cause }),
            };
            StoreMessage::PageRead { plugins, session_id, batch_id, result }
          };
          Self::pipe(ctx, call);
        },
        | PersistenceCommand::WriteBatch { session_id, batch_id, batches } => {
          let call = async move {
            let result = match resolve_journal(&*plugins, journal_id.as_ref()) {
              | Ok(journal) => journal.write_messages_erased(batches).await,
              | Err(error) => Err(error),
            };
            StoreMessage::Written { plugins, session_id, batch_id, result }
          };
          Self::pipe(ctx, call);
        },
        | other => return Err(EffectorError::StoreTerminated(format!("unsupported storage command {other:?}"))),
      }
    }
    Ok(())
  }

  /// Sends the message of `call` to this actor, or [`StoreMessage::CallPanicked`] when a panic ends it.
  fn pipe(ctx: &mut dyn ActorContext<StoreMessage<E>>, call: impl PortFuture<Output = StoreMessage<E>> + 'static) {
    ctx.pipe_to_self(JournalCall::new(async move { Ok(call.await) }), Self::unwrap);
  }

  fn unwrap(answer: Result<StoreMessage<E>, PipedFailure<Infallible>>) -> StoreMessage<E> {
    match answer {
      | Ok(message) => message,
      | Err(PipedFailure::Panicked(panic)) => StoreMessage::CallPanicked(panic),
      | Err(PipedFailure::Failed(never)) => match never {},
    }
  }

  fn encode(&self, event: &E) -> Result<JournalRecord, EffectorError> {
    // The kernel assigns the sequence number and the writer.
    let repr = PersistentRepr {
      persistence_id: self.config.persistence.persistence_id.clone(),
      sequence_nr: 0,
      writer_uuid: String::new(),
      timestamp_millis: (self.config.clock)(),
      manifest: self.config.adapter.manifest(event),
      tags: Vec::new(),
      deleted: false,
      payload: self.config.adapter.adapt_to_journal(event),
      sender: None,
    };
    repr.to_journal_record(&self.serialization).map_err(|error| EffectorError::EventConversion(error.to_string()))
  }

  fn decode(&self, record: &JournalRecord) -> Result<Vec<E>, EffectorError> {
    let repr = PersistentRepr::from_journal_record(record, &self.serialization)
      .map_err(|error| EffectorError::EventConversion(error.to_string()))?;
    let events = self.config.adapter.adapt_from_journal(&repr.payload, &repr.manifest);
    events.map_err(|error| EffectorError::EventConversion(error.to_string()))
  }

  fn reply(&self, ctx: &dyn ActorContext<StoreMessage<E>>, reply: StoreReply<S, E>) {
    self.reply_to.tell((ctx.self_ref(), reply));
  }
}

impl<S: Send + 'static, E: Send + 'static> ExtensibleBehavior<StoreMessage<E>> for EventSourcedStoreActor<S, E> {
  fn receive(
    &self,
    ctx: &mut dyn ActorContext<StoreMessage<E>>,
    message: StoreMessage<E>,
  ) -> Result<Behavior<StoreMessage<E>>, ActorError> {
    let taken = self.state.lock().take();
    let Some(mut state) = taken else {
      return Ok(Behaviors::stopped());
    };
    if let Err(error) = self.handle(ctx, &mut state, message) {
      self.reply(ctx, StoreReply::Failed(error));
      return Ok(Behaviors::stopped());
    }
    *self.state.lock() = Some(state);
    Ok(Behaviors::same())
  }

  fn receive_signal(
    &self,
    _ctx: &mut dyn ActorContext<StoreMessage<E>>,
    _signal: &Signal,
  ) -> Result<Behavior<StoreMessage<E>>, ActorError> {
    Ok(Behaviors::unhandled())
  }
}
