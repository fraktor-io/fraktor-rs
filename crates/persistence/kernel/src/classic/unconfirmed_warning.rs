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

//! Warning message sent to a persistent actor when unconfirmed deliveries reach the warning threshold.

use alloc::vec::Vec;
use core::mem;

use fraktor_actor_kernel::kernel::{actor::actor_path::ActorPath, drop_one_by_one::DropOneByOne, message::Message};

use crate::delivery::UnconfirmedDelivery;

/// Sent to the actor itself when one or more deliveries remain unconfirmed after
/// `warn_after_number_of_unconfirmed_attempts` (`AtLeastOnceDelivery.scala:62,333-341`).
#[derive(Clone)]
pub struct UnconfirmedWarning {
  /// Deliveries that reached the warning attempt count on the latest redelivery tick.
  pub unconfirmed_deliveries: Vec<UnconfirmedDelivery<ActorPath, Message>>,
}

impl Drop for UnconfirmedWarning {
  /// Drops one delivery at a time and keeps the panic of each message inside.
  fn drop(&mut self) {
    drop(DropOneByOne(mem::take(&mut self.unconfirmed_deliveries)));
  }
}
