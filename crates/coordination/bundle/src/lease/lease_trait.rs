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

//! The operations of a lease.

use super::{LeaseFuture, LeaseLostCallback, LeaseSettings};

/// A named resource that one owner at a time holds (`scaladsl/Lease.scala:21-63`).
///
/// An operation starts when its method is called, as a Scala `Future` does. It goes on when the
/// caller drops the [`LeaseFuture`].
pub trait Lease: Send + Sync {
  /// Returns the settings that the lease was made with.
  fn settings(&self) -> &LeaseSettings;

  /// Tries to acquire the lease for its [owner](LeaseSettings::owner_name).
  ///
  /// The answer is `true` when the owner holds the lease now, and `false` when it certainly does
  /// not, for example because another owner holds it. It is an error when the lease might not have
  /// been acquired, for example because the lease resource did not answer in time.
  ///
  /// The owner holds the lease until it [releases](Self::release) it. An implementation will
  /// typically also take it away from an owner that cannot keep its authority, for example because
  /// it crashed or was cut off from the lease resource for too long.
  fn acquire(&self) -> LeaseFuture;

  /// Does what [`acquire`](Self::acquire) does, and calls `lease_lost` when the owner loses the
  /// lease.
  ///
  /// An implementation does not call `lease_lost` before the returned future has ended.
  fn acquire_with_callback(&self, lease_lost: LeaseLostCallback) -> LeaseFuture;

  /// Releases the lease, so that another owner can acquire it.
  fn release(&self) -> LeaseFuture;

  /// Returns whether the owner certainly still holds the lease.
  ///
  /// `false` means that the owner might not hold it. [`acquire`](Self::acquire) and
  /// [`release`](Self::release) tell for certain.
  fn check_lease(&self) -> bool;
}
