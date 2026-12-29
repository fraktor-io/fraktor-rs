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

//! A message that a worker has not confirmed.

use fraktor_actor_kernel::kernel::Done;

use crate::actor_ref::ActorRef;

/// `Unconfirmed` (`WorkPullingProducerControllerImpl.scala:89-93`).
pub(super) struct Unconfirmed<T> {
  /// Sequence number in the durable queue.
  pub(super) total_seq_nr: u64,
  /// Sequence number that the message has for its worker.
  pub(super) out_seq_nr: u64,
  pub(super) message: T,
  pub(super) reply_to: Option<ActorRef<Done>>,
}
