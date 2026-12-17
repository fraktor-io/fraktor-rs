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

//! Dynamic fan-in and fan-out hubs (`Hub.scala`): [`MergeHub`], [`BroadcastHub`] and
//! [`PartitionHub`].
//!
//! Each hub is the state its producer and consumer stages share. Peers attach and detach
//! while the hub runs, and closing the hub completes or fails every attached peer.

mod broadcast_hub;
mod broadcast_hub_consumer;
mod hub_peer_status;
mod hub_poll;
mod merge_hub;
mod merge_hub_producer;
mod partition_hub;
mod partition_hub_consumer;

pub use broadcast_hub::BroadcastHub;
pub use broadcast_hub_consumer::BroadcastHubConsumer;
pub use hub_peer_status::HubPeerStatus;
pub use hub_poll::HubPoll;
pub use merge_hub::MergeHub;
pub use merge_hub_producer::MergeHubProducer;
pub use partition_hub::PartitionHub;
pub use partition_hub_consumer::PartitionHubConsumer;
