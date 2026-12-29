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

//! What a work pulling producer controller handles.

use alloc::{string::String, vec::Vec};

use fraktor_actor_typed_domain::DurableQueueAttempt;

use super::{Job, RequestNext, WorkerStats};
use crate::{
  actor_ref::ActorRef,
  delivery::{self, durable_producer_queue::State, ConsumerController},
};

#[derive(Clone, Debug)]
pub(super) enum Command<T> {
  Start(ActorRef<RequestNext<T>>),
  GetWorkerStats(ActorRef<WorkerStats>),
  Job(Job<T>),
  CurrentWorkers(Vec<ActorRef<ConsumerController<T>>>),
  WorkerRequestNext(delivery::RequestNext<T>),
  /// The worker with this key has confirmed a message.
  Ack {
    out_key: String,
    seq_nr: u64,
  },
  AskTimeout {
    out_key: String,
    seq_nr: u64,
  },
  LoadStateReply(State<T>),
  LoadStateFailed(DurableQueueAttempt),
  StoreMessageSentCompleted {
    seq_nr: u64,
  },
  StoreMessageSentFailed {
    seq_nr: u64,
    attempt: DurableQueueAttempt,
  },
  DurableQueueTerminated,
}
