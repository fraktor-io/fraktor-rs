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

//! The heartbeat messages of the classic remote watcher (`RemoteWatcher.scala:52-53`).
//!
//! Artery sends [`ArteryHeartbeat`](crate::kernel::serialization::artery::ArteryHeartbeat) and
//! [`ArteryHeartbeatRsp`](crate::kernel::serialization::artery::ArteryHeartbeatRsp) instead.

mod remote_watcher_heartbeat;
mod remote_watcher_heartbeat_rsp;

pub use remote_watcher_heartbeat::RemoteWatcherHeartbeat;
pub use remote_watcher_heartbeat_rsp::RemoteWatcherHeartbeatRsp;
