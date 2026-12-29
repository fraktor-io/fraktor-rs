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

//! Where a message comes from before a worker gets it.

use super::HandOver;

/// `wasStashed` of `Msg`, or `ResendDurableMsg` (`WorkPullingProducerControllerImpl.scala:117-123`).
#[derive(Clone, Debug)]
pub(super) enum Origin {
  /// The producer has just sent it.
  Producer,
  /// It was in the stash, or a worker that left did not confirm it. It does not answer the open
  /// request to the producer.
  Stash,
  /// It is in the durable queue already, for a worker that is gone.
  DurableQueue(HandOver),
}
