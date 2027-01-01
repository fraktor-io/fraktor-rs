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

//! Serializable snapshot of [`crate::delivery::AtLeastOnceDelivery`] state across restarts.

use alloc::vec::Vec;
use core::mem;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use super::UnconfirmedDelivery;

/// Captures the highest issued delivery id and all currently unconfirmed deliveries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeliverySnapshot<D, M> {
  /// Highest delivery identifier issued before the snapshot was taken (`0` if none).
  pub current_delivery_id: u64,
  /// Ordered list of deliveries still awaiting confirmation.
  pub unconfirmed_deliveries: Vec<UnconfirmedDelivery<D, M>>,
}

impl<D, M> Drop for DeliverySnapshot<D, M> {
  /// Drops one delivery at a time and keeps the panic of each value inside.
  fn drop(&mut self) {
    drop(DropOneByOne(mem::take(&mut self.unconfirmed_deliveries)));
  }
}
