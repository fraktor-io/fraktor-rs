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

//! Unconfirmed delivery entry tracked by [`crate::delivery::AtLeastOnceDelivery`].

/// A single delivery awaiting confirmation from its destination.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnconfirmedDelivery<D, M> {
  /// Monotonically increasing 1-based delivery identifier.
  pub delivery_id: u64,
  /// Logical destination identifier or path.
  pub destination: D,
  /// Message payload sent to `destination`.
  pub message: M,
}
