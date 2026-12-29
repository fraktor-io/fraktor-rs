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

//! Journal with a controllable timer task for open writes.

use std::{
  future::Future,
  num::NonZeroUsize,
  pin::Pin,
  sync::{mpsc, Arc},
  thread::{self, Thread},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  extension::PersistenceSetup,
  journal::protocol::{AtomicWrite, PersistentEnvelope, WriteMessages},
};
use fraktor_persistence_port::journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback, WriteResult};
use fraktor_persistence_testkit::{dilated, memory::InMemoryJournal};
use fraktor_testkit::test_kit::TestProbe;
use tokio::{runtime::Handle, sync::oneshot, time::sleep};

/// Runtime, release signal, worker threads and independent storage completion.
pub type OpenWrite = (Handle, oneshot::Sender<bool>, [Thread; 2], oneshot::Receiver<bool>);

/// Journal that awaits a timer on each call and can pause individual writes.
pub struct TokioTimerJournal {
  /// Reports the runtime and a sender that resumes the write or triggers a panic.
  pub started: Option<mpsc::Sender<OpenWrite>>,
  /// Receives writes after the timer task finishes.
  pub inner: Arc<InMemoryJournal>,
}

impl JournalPort for TokioTimerJournal {
  type DeleteFuture<'a>
    = Pin<Box<dyn Future<Output = Result<(), JournalError>> + Send + 'a>>
  where
    Self: 'a;
  type HighestSeqNrFuture<'a>
    = Pin<Box<dyn Future<Output = Result<u64, JournalError>> + Send + 'a>>
  where
    Self: 'a;
  type ReplayFuture<'a>
    = Pin<Box<dyn Future<Output = Result<(), JournalError>> + Send + 'a>>
  where
    Self: 'a;
  type WriteFuture<'a>
    = Pin<Box<dyn Future<Output = WriteResult> + Send + 'a>>
  where
    Self: 'a;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let inner = Arc::clone(&self.inner);
    let started = self.started.clone();
    let created = thread::current();
    Box::pin(async move {
      let (finished, completion) = oneshot::channel();
      if let Some(started) = started {
        let (resume, released) = oneshot::channel();
        let timer = tokio::spawn(async move {
          let panic_on_poll = released.await.expect("resume write");
          sleep(dilated(Duration::from_millis(1))).await;
          panic_on_poll
        });
        started.send((Handle::current(), resume, [created, thread::current()], completion)).expect("signal open write");
        let panic_on_poll = timer.await.map_err(|error| {
          assert!(error.is_cancelled(), "timer task panicked: {error}");
          JournalError::Unavailable("write timer cancelled".into())
        })?;
        assert!(!panic_on_poll, "journal poll failed");
      }
      sleep(dilated(Duration::from_millis(1))).await;
      let result = inner.write_messages(batches).await;
      let _reported = finished.send(result.is_ok());
      result
    })
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let inner = Arc::clone(&self.inner);
    let pid = persistence_id.to_owned();
    Box::pin(async move {
      sleep(dilated(Duration::from_millis(1))).await;
      inner.replay_messages(&pid, from_sequence_nr, to_sequence_nr, max, recovery_callback).await
    })
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    let inner = Arc::clone(&self.inner);
    let pid = persistence_id.to_owned();
    Box::pin(async move {
      sleep(dilated(Duration::from_millis(1))).await;
      inner.delete_messages_to(&pid, to_sequence_nr).await
    })
  }

  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a> {
    let inner = Arc::clone(&self.inner);
    let pid = persistence_id.to_owned();
    Box::pin(async move {
      sleep(dilated(Duration::from_millis(1))).await;
      inner.read_highest_sequence_nr(&pid, from_sequence_nr).await
    })
  }
}

/// Creates a real actor system with the supplied persistence plugins.
///
/// # Panics
///
/// Panics when the system does not start.
pub fn system_with_persistence(persistence: PersistenceSetup) -> ActorSystem {
  let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5)))
    .with_setup(persistence);
  ActorSystem::with_setup("TokioPersistencePlugin", Arc::new(ChannelBoundary::new()), setup)
}

/// Builds a single-event request protected by the journal circuit breaker.
///
/// # Panics
///
/// Panics if the journal refuses a nonempty single-event batch.
pub fn write_request(entity_id: &str, probe: &TestProbe) -> WriteMessages {
  let seq = 1;
  let repr = PersistentRepr {
    persistence_id: entity_id.into(),
    sequence_nr: seq,
    writer_uuid: "writer-1".into(),
    timestamp_millis: 0,
    manifest: Default::default(),
    tags: Vec::new(),
    deleted: false,
    payload: Message::new(format!("ev-{seq}")),
    sender: None,
  };
  let batch = AtomicWrite::new(vec![Arc::new(repr)]).expect("non-empty batch");
  WriteMessages::new(vec![PersistentEnvelope::Atomic(batch)], probe.ref_handle(), 1)
}
