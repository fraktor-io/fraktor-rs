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

//! What the timers of the outbound streams need of their association (`Association.scala:655-747`).

use alloc::string::String;

use fraktor_remote_kernel_domain::association_state::RemoteUidState;

/// The association behind the timers of [`OutboundStreams`](super::OutboundStreams).
pub trait TimedAssociation: Send + Sync {
  /// When the association was last used, on the clock of the streams (`lastUsedTimestamp`).
  fn last_used_nanos(&self) -> u64;

  /// What the association knows of the UID of its peer (`uniqueRemoteAddressState`).
  fn uid_state(&self) -> RemoteUidState;

  /// Quarantines the peer. Without a UID nothing happens (`quarantine(reason)`).
  fn quarantine(&self, reason: String);
}
