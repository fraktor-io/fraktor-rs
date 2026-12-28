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

//! A payload whose sender is told when the consumer confirms it.

use crate::actor_ref::ActorRef;

/// Sent to [`super::RequestNext::ask_next_to`] instead of a bare payload.
/// `reply_to` receives the message's sequence number once the consumer
/// confirms it.
#[derive(Clone, Debug)]
pub struct MessageWithConfirmation<T> {
  /// Payload supplied by the producer.
  pub message: T,
  /// Receives the sequence number after the consumer's confirmation.
  pub reply_to: ActorRef<u64>,
}
