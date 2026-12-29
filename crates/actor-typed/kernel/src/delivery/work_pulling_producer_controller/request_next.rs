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

//! The demand of the workers, as the producer sees it.

use super::MessageWithConfirmation;
use crate::actor_ref::ActorRef;

/// Allows the producer to send one message to one of the two references. The producer waits for the
/// next `RequestNext` before it sends another one (`WorkPullingProducerController.scala:130`).
#[derive(Clone, Debug)]
pub struct RequestNext<T> {
  /// Destination for one payload.
  pub send_next_to: ActorRef<T>,
  /// Destination for one payload whose sender wants a reply.
  pub ask_next_to: ActorRef<MessageWithConfirmation<T>>,
}
