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

//! Producer controller protocol.

use fraktor_actor_typed_domain::{DeliveryWindow, DurableQueueAttempt};

use super::{
  durable_producer_queue::{MessageSent, State},
  ConsumerController, MessageWithConfirmation, RequestNext,
};
use crate::actor_ref::ActorRef;

#[derive(Clone, Debug)]
pub(super) enum ProducerCommand<T> {
  Start(ActorRef<RequestNext<T>>),
  Register(ActorRef<ConsumerController<T>>),
  Send(T),
  SendWithConfirmation(MessageWithConfirmation<T>),
  Request { registration_id: u64, window: DeliveryWindow, support_resend: bool, via_timeout: bool },
  Ack { registration_id: u64, seq_nr: u64 },
  Resend { registration_id: u64, from_seq_nr: u64 },
  ResendFirst,
  SendChunk,
  LoadStateReply(State<T>),
  LoadStateFailed(DurableQueueAttempt),
  StoreMessageSentCompleted { seq_nr: u64 },
  StoreMessageSentFailed { sent: MessageSent<T>, attempt: DurableQueueAttempt },
  DurableQueueTerminated,
}
