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

//! What an owner may do with a lease, for the implementations of [`Lease`](super::Lease).

use fraktor_coordination_domain::{self as domain, LeaseHolder};

/// Returns whether `owner` gets a lease that `holder` holds. `None` is a free lease.
///
/// It does unless another owner holds the lease (`Lease.scala:24-28`). An owner that holds the lease
/// already keeps it.
#[must_use]
pub fn can_acquire(holder: Option<&str>, owner: &str) -> bool {
  domain::can_acquire(seen_by(holder, owner))
}

/// Returns whether `owner` holds a lease that `holder` holds. `None` is a free lease.
///
/// Only the release of the holder frees a lease (`Lease.scala:32-33`).
#[must_use]
pub fn holds_lease(holder: Option<&str>, owner: &str) -> bool {
  domain::holds_lease(seen_by(holder, owner))
}

fn seen_by(holder: Option<&str>, owner: &str) -> LeaseHolder {
  match holder {
    | None => LeaseHolder::Vacant,
    | Some(holder) if holder == owner => LeaseHolder::SameOwner,
    | Some(_) => LeaseHolder::OtherOwner,
  }
}
