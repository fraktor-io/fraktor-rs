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

//! Lifecycle of a producer or consumer attached to a hub.

use crate::kernel::error::StreamError;

/// Where a hub peer is in its attachment lifecycle.
#[derive(Clone, Debug)]
pub enum HubPeerStatus {
  /// Registered, waiting for the hub to process the registration.
  Pending,
  /// Attached and exchanging elements with the hub.
  Active,
  /// Completed by the hub (`HubCompleted(None)`, or `MergeHub.Cancel` for a producer).
  Completed,
  /// Failed by the hub (`HubCompleted(Some(ex))`).
  Failed(StreamError),
  /// Detached by the peer itself (producer finished or consumer cancelled).
  Detached,
}

impl HubPeerStatus {
  pub(crate) const fn is_live(&self) -> bool {
    matches!(self, Self::Pending | Self::Active)
  }

  pub(crate) const fn is_active(&self) -> bool {
    matches!(self, Self::Active)
  }

  pub(crate) fn closed_by(failure: Option<&StreamError>) -> Self {
    failure.map_or(Self::Completed, |error| Self::Failed(error.clone()))
  }
}
