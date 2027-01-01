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

//! Result of one redelivery timer tick in [`crate::delivery::AtLeastOnceDelivery`].

use alloc::vec::Vec;
use core::mem;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use super::UnconfirmedDelivery;

/// Deliveries to resend and unconfirmed warnings raised during a single redelivery tick.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedeliveryTick<D, M> {
  /// Overdue unconfirmed deliveries selected within the configured burst limit.
  pub redeliveries: Vec<UnconfirmedDelivery<D, M>>,
  /// Deliveries whose redelivery count reached `warn_after_attempts` on this tick.
  pub warnings: Vec<UnconfirmedDelivery<D, M>>,
}

impl<D, M> Drop for RedeliveryTick<D, M> {
  /// Drops one delivery at a time and keeps the panic of each value inside.
  fn drop(&mut self) {
    drop(DropOneByOne(mem::take(&mut self.redeliveries)));
    drop(DropOneByOne(mem::take(&mut self.warnings)));
  }
}
