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

//! The delivery decision for a recipient piped to an ask.

/// What `pipe_to` does with a recipient given the ask's current outcome.
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub enum AskPipeDelivery {
  /// The ask is still pending: queue the recipient until it settles.
  Queue,
  /// The ask already settled with a successful reply: deliver it immediately.
  DeliverReply,
  /// The ask already settled with a failure reply: deliver it immediately.
  DeliverFailure,
  /// The ask already timed out: deliver the timeout failure immediately.
  DeliverTimeout,
}
