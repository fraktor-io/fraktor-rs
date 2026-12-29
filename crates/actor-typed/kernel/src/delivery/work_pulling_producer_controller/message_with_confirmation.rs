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

//! A message whose sender wants a reply.

use fraktor_actor_kernel::kernel::Done;

use crate::actor_ref::ActorRef;

/// Sends one message, and tells `reply_to` when a worker has processed and confirmed it. With a
/// durable queue the reply comes when the message is stored
/// (`WorkPullingProducerController.scala:143`).
#[derive(Clone, Debug)]
pub struct MessageWithConfirmation<T> {
  /// Payload supplied by the producer.
  pub message: T,
  /// Receives [`Done`] after storage or confirmation.
  pub reply_to: ActorRef<Done>,
}
