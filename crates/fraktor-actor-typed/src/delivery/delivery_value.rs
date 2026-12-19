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

//! Message offered to the consumer.

use alloc::string::String;

use super::Confirmed;
use crate::actor_ref::ActorRef;

/// A single message awaiting confirmation. Send exactly one [`Confirmed`]
/// to [`Self::confirm_to`] before processing the next delivery.
#[derive(Clone, Debug)]
pub struct Delivery<T> {
  /// Stable identifier of the producer.
  pub producer_id: String,
  /// Sequence number assigned by the producer controller, starting at one.
  pub seq_nr:      u64,
  /// Payload supplied by the producer.
  pub message:     T,
  /// Address for the consumer's acknowledgement.
  pub confirm_to:  ActorRef<Confirmed>,
}
