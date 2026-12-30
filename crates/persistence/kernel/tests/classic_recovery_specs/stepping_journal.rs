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

//! `persistence/src/test/scala/org/apache/pekko/persistence/journal/SteppingInmemJournal.scala`:
//! a journal that does nothing until a token lets it do one operation.

use std::{
  collections::VecDeque,
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, ActorContext},
  message::Message,
  pattern::circuit_breaker::config::CircuitBreakerSettings,
};
use fraktor_persistence_kernel::{
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::{AsyncWriteJournal, JournalSettings},
};
use fraktor_persistence_port::journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback, WriteResult};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

use crate::fixture::{dilated, single_expect, Events};

pub(crate) const STEPPING_JOURNAL: &str = "pekko.persistence.journal.stepping-inmem";

struct Token;

#[derive(Clone)]
struct TokenConsumed;

/// `Promise`: the result of an operation that a token has not started yet.
struct Answer<T>(Arc<Mutex<(Option<T>, Option<Waker>)>>);

impl<T> Answer<T> {
  fn new() -> Self {
    Self(Arc::new(Mutex::new((None, None))))
  }

  fn complete(&self, result: T) {
    let waker = {
      let mut state = self.0.lock().expect("answer");
      state.0 = Some(result);
      state.1.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

impl<T> Future for Answer<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<T> {
    let mut state = self.0.lock().expect("answer");
    if let Some(result) = state.0.take() {
      return Poll::Ready(result);
    }
    state.1 = Some(context.waker().clone());
    Poll::Pending
  }
}

/// `Future.sequence` over the atomic writes of one request. Each write takes a token of its own.
pub(crate) struct Writes(VecDeque<Answer<()>>);

impl Future for Writes {
  type Output = WriteResult;

  fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<WriteResult> {
    while let Some(write) = self.0.front_mut() {
      if Pin::new(write).poll(context).is_pending() {
        return Poll::Pending;
      }
      self.0.pop_front();
    }
    Poll::Ready(Ok(Vec::new()))
  }
}

type Operation = Box<dyn FnOnce() + Send>;

/// `queuedOps` and `queuedTokenRecipients`.
#[derive(Default)]
struct Queues {
  operations: VecDeque<Operation>,
  token_recipients: VecDeque<ActorRef>,
}

#[derive(Clone, Default)]
struct SteppingInmemJournal {
  events: Events,
  queues: Arc<Mutex<Queues>>,
}

impl SteppingInmemJournal {
  /// `doOrEnqueue`.
  fn do_or_enqueue<T: Send + 'static>(&self, operation: impl FnOnce() -> T + Send + 'static) -> Answer<T> {
    let answer = Answer::new();
    let promise = Answer(Arc::clone(&answer.0));
    let operation: Operation = Box::new(move || promise.complete(operation()));
    let recipient = {
      let mut queues = self.queues.lock().expect("queues");
      match queues.token_recipients.pop_front() {
        | Some(recipient) => recipient,
        | None => {
          queues.operations.push_back(operation);
          return answer;
        },
      }
    };
    operation();
    recipient.tell(TokenConsumed, recipient.no_sender());
    answer
  }

  /// `receivePluginInternal`.
  fn receive(&self, context: &ActorContext<'_>, message: Message) -> Option<Message> {
    if !message.is::<Token>() {
      return Some(message);
    }
    let operation = {
      let mut queues = self.queues.lock().expect("queues");
      let operation = queues.operations.pop_front();
      if operation.is_none() {
        queues.token_recipients.push_back(context.sender());
      }
      operation
    };
    if let Some(operation) = operation {
      operation();
      context.sender().tell(TokenConsumed, context.self_ref());
    }
    None
  }
}

impl JournalPort for SteppingInmemJournal {
  type DeleteFuture<'a> = Answer<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Answer<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Answer<Result<(), JournalError>>;
  type WriteFuture<'a> = Writes;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let write = |batch| {
      let events = self.events.clone();
      self.do_or_enqueue(move || events.write(batch))
    };
    Writes(batches.into_iter().map(write).collect())
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let (events, persistence_id) = (self.events.clone(), persistence_id.to_owned());
    self.do_or_enqueue(move || events.replay(&persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback))
  }

  fn read_highest_sequence_nr(&self, persistence_id: &str, _: u64) -> Self::HighestSeqNrFuture<'_> {
    let (events, persistence_id) = (self.events.clone(), persistence_id.to_owned());
    self.do_or_enqueue(move || Ok(events.highest_sequence_nr(&persistence_id)))
  }

  fn delete_messages_to(&self, persistence_id: &str, to_sequence_nr: u64) -> Self::DeleteFuture<'_> {
    let (events, persistence_id) = (self.events.clone(), persistence_id.to_owned());
    self.do_or_enqueue(move || {
      events.delete(&persistence_id, to_sequence_nr);
      Ok(())
    })
  }
}

/// `SteppingInmemJournal.config`: a stepping journal with its own recovery timeout.
pub(crate) fn stepping_plugin(recovery_event_timeout: Duration) -> PluginSettings {
  // An operation without a token must outlast the recovery timeout.
  let breaker = CircuitBreakerSettings::new(10, dilated(Duration::from_secs(60)), dilated(Duration::from_secs(30)));
  let settings =
    JournalSettings::new().with_recovery_event_timeout(recovery_event_timeout).with_circuit_breaker(breaker);
  let journal = SteppingInmemJournal::default();
  PluginSettings::new(move |_, _| {
    let journal = journal.clone();
    let receive = |journal: &SteppingInmemJournal, context: &mut ActorContext<'_>, message: Message| {
      Ok::<_, ActorError>(journal.receive(context, message))
    };
    Ok(AsyncWriteJournal::props_with_plugin_internal(move || journal.clone(), receive))
  })
  .with_journal(settings)
}

pub(crate) fn stepping_setup() -> PersistenceSetup {
  PersistenceSetup::new()
    .with_plugin(STEPPING_JOURNAL, stepping_plugin(dilated(Duration::from_secs(30))))
    .with_default_journal(STEPPING_JOURNAL)
}

/// The journal of a spec, and who sends it tokens.
pub(crate) struct Stepper {
  journal: ActorRef,
  probe: TestProbe,
}

impl Stepper {
  /// `SteppingInmemJournal.getRef`.
  pub(crate) fn of(spec: &mut FraktorSpec, plugin_id: &str) -> Self {
    let persistence = Persistence::get(&spec.system().downgrade()).expect("persistence extension");
    let journal = persistence.journal_for(plugin_id).expect("the stepping journal");
    Self { journal, probe: TestProbe::new(spec.system_mut()) }
  }

  /// `SteppingInmemJournal.step`: lets the journal do one operation and waits for its end.
  pub(crate) fn step(&mut self) {
    self.probe.send(&self.journal, Token);
    self.probe.expect_msg_type_within::<TokenConsumed>(single_expect());
  }
}
