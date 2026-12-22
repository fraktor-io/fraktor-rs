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

//! Result of one poll on a hub.

use crate::kernel::{error::StreamError, hub::HubPeerStatus};

/// What a hub hands to the peer that polls it.
#[derive(Debug)]
pub enum HubPoll<T> {
  /// The next element.
  Element(T),
  /// Nothing is available yet.
  Empty,
  /// The peer has reached normal completion.
  Completed,
  /// The hub failed with the given error.
  Failed(StreamError),
}

impl<T> HubPoll<T> {
  pub(crate) fn from_status(status: &HubPeerStatus) -> Self {
    match status {
      | HubPeerStatus::Completed => Self::Completed,
      | HubPeerStatus::Failed(error) => Self::Failed(error.clone()),
      | HubPeerStatus::Pending | HubPeerStatus::Active | HubPeerStatus::Detached => Self::Empty,
    }
  }
}
