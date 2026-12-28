// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Messages of `#actor-sink-ref-with-backpressure`.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_stream_kernel::kernel::error::StreamError;

use super::Ack;

/// What a backpressured sink tells its target actor.
#[derive(Clone, Debug)]
pub enum AckProtocol {
  /// Opens the stream. The first [`Ack`] asks for the first element.
  Init(ActorRef<Ack>),
  /// Carries one stream element, which the actor acknowledges.
  Message(ActorRef<Ack>, String),
  /// The stream completed.
  Complete,
  /// The stream failed.
  Fail(StreamError),
}
