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

//! A payload whose sender requests an acknowledgement.

use crate::actor_ref::ActorRef;

/// Sent to [`super::RequestNext::ask_next_to`] instead of a bare payload.
/// With a durable queue, `reply_to` receives the sequence number once the queue
/// stores the message, even if the consumer has yet to process it. Without a
/// durable queue, the reply follows the consumer's confirmation.
#[derive(Clone, Debug)]
pub struct MessageWithConfirmation<T> {
  /// Payload supplied by the producer.
  pub message: T,
  /// Receives the sequence number after storage or consumer confirmation.
  pub reply_to: ActorRef<u64>,
}
