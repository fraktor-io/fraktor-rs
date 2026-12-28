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

//! What an owner may do with a lease.

use crate::lease_holder::LeaseHolder;

#[cfg(test)]
#[path = "lease_ownership_test.rs"]
mod tests;

/// Returns whether the owner gets the lease when it acquires it now.
///
/// It does unless another owner holds the lease (`Lease.scala:24-28`). An owner that holds the lease
/// already keeps it.
#[must_use]
pub const fn can_acquire(holder: LeaseHolder) -> bool {
  match holder {
    | LeaseHolder::Vacant | LeaseHolder::SameOwner => true,
    | LeaseHolder::OtherOwner => false,
  }
}

/// Returns whether the owner holds the lease, so that its release frees it.
///
/// The release of any other owner changes nothing, because the holder keeps the lease until it
/// releases it itself (`Lease.scala:32-33`).
#[must_use]
pub const fn holds_lease(holder: LeaseHolder) -> bool {
  match holder {
    | LeaseHolder::SameOwner => true,
    | LeaseHolder::Vacant | LeaseHolder::OtherOwner => false,
  }
}
