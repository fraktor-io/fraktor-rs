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

//! Commands accepted by [`ping_coordinator`](super::ping_coordinator).

use fraktor_actor_typed_kernel::receptionist::Listing;

/// Protocol of the `PingManager`-equivalent coordinator that discovers services with
/// `Receptionist::find`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PingCoordinatorCommand {
  /// Queries the receptionist for all registered `PingService` instances and pings each one.
  PingAll,
  /// Adapted `Receptionist::Listing` reply from a `Find` query.
  ListingResponse(Listing),
}
