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

//! `RemoteWatcher.HeartbeatRsp(addressUid)` (`RemoteWatcher.scala:53`).

/// Answers a [`RemoteWatcherHeartbeat`](super::RemoteWatcherHeartbeat) with the UID of the answering system.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoteWatcherHeartbeatRsp {
  address_uid: i32,
}

impl RemoteWatcherHeartbeatRsp {
  /// Creates the answer of the system with `address_uid`.
  #[must_use]
  pub const fn new(address_uid: i32) -> Self {
    Self { address_uid }
  }

  /// The UID of the answering system, which is the low 32 bits of its long UID.
  #[must_use]
  pub const fn address_uid(self) -> i32 {
    self.address_uid
  }
}
