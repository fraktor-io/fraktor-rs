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

//! The hubs of `Hub.scala`: [`broadcast`] and [`merge`], and the state shared by the peers of a
//! [`PartitionHub`].

pub mod broadcast;
pub mod merge;

mod hub_peer_status;
mod hub_poll;
mod partition_hub;
mod partition_hub_consumer;
mod partition_hub_source;

pub use hub_peer_status::HubPeerStatus;
pub use hub_poll::HubPoll;
pub use partition_hub::PartitionHub;
pub use partition_hub_consumer::PartitionHubConsumer;
pub use partition_hub_source::PartitionHubSource;
