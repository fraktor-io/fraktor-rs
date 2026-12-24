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

//! A journal whose writes stay open until the test lets it answer.

use std::{
  future::{ready, Future, Ready},
  pin::Pin,
};

use fraktor_persistence_adaptor_tokio::{
  driver::TokioDriver,
  supervisor::{TokioPersistenceRequest, TokioTaskSupervisor},
  TokioPluginRegistry,
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback, WriteResult},
  PersistencePluginId,
};
use tokio::sync::watch;

struct OpenJournal(watch::Receiver<bool>);

/// A supervisor over an open journal, which answers every write after the sender has sent `true`.
///
/// The replies have no order, so each one shows the end of its own call. `supervised_overlap` covers ordered replies.
pub(crate) fn open_supervisor() -> (watch::Sender<bool>, TokioTaskSupervisor<TokioPluginRegistry>) {
  let (answer, answers) = watch::channel(false);
  let id = PersistencePluginId::new("open.journal").expect("plugin id");
  let mut registry = TokioPluginRegistry::new();
  registry.register_journal(id.clone(), OpenJournal(answers));
  registry.set_default_journal(id);
  let supervisor = TokioTaskSupervisor::new(registry, TokioDriver::new()).with_write_response_global_order(false);
  (answer, supervisor)
}

pub(crate) fn write() -> TokioPersistenceRequest {
  TokioPersistenceRequest::WriteMessages { plugin_id: None, batches: Vec::new() }
}

impl JournalPort for OpenJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type WriteFuture<'a> = Pin<Box<dyn Future<Output = WriteResult> + Send + 'a>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let mut answers = self.0.clone();
    Box::pin(async move {
      answers.wait_for(|answer| *answer).await.expect("the test keeps the sender");
      Ok(vec![Ok(()); batches.len()])
    })
  }

  fn replay_messages<'a>(&'a self, _: &'a str, _: u64, _: u64, _: u64, _: RecoveryCallback) -> Self::ReplayFuture<'a> {
    ready(Ok(()))
  }

  fn delete_messages_to<'a>(&'a self, _: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn read_highest_sequence_nr<'a>(&'a self, _: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    ready(Ok(0))
  }
}
