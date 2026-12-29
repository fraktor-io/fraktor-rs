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

//! The place that a message had in the durable queue.

use crate::delivery::durable_producer_queue::ConfirmationQualifier;

/// Under which sequence and qualifier a message is stored that goes to another worker
/// (`WorkPullingProducerControllerImpl.scala:111`).
#[derive(Clone, Debug)]
pub(super) struct HandOver {
  pub(super) qualifier: ConfirmationQualifier,
  pub(super) seq_nr: u64,
}
