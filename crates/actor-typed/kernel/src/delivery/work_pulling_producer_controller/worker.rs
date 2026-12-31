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

//! A registered worker.

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::collections::drop_one_by_one::DropOneByOne;

use super::Unconfirmed;
use crate::{
  actor_ref::ActorRef,
  delivery::{
    durable_producer_queue::ConfirmationQualifier, ConsumerController, MessageWithConfirmation, ProducerController,
  },
};

/// `OutState` (`WorkPullingProducerControllerImpl.scala:80-87`).
pub(super) struct Worker<T> {
  pub(super) producer_controller: ActorRef<ProducerController<T>>,
  pub(super) consumer_controller: ActorRef<ConsumerController<T>>,
  /// Name of the producer controller.
  pub(super) qualifier: ConfirmationQualifier,
  /// Sequence number that the next message gets from the producer controller.
  pub(super) seq_nr: u64,
  pub(super) unconfirmed: DropOneByOne<Vec<Unconfirmed<T>>>,
  /// Present while the worker has demand.
  pub(super) ask_next_to: Option<ActorRef<MessageWithConfirmation<T>>>,
}
