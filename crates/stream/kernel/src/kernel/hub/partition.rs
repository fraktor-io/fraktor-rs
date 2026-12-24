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

//! `PartitionHub` (`Hub.scala:1003-1575`): one producer, and a function that sends each element to one of
//! the consumers.
//!
//! The sink stage calls the partitioner and puts each element into the queue of the chosen consumer. The
//! consumers take the elements out of their queues directly, and tell the hub through its async callback
//! when it can go on.

mod consumer_event;
mod consumer_info;
mod consumer_logic;
mod consumer_queues;
mod hub_event;
mod hub_logic;
mod partition_hub;
mod partition_hub_source;

pub use consumer_info::ConsumerInfo;
pub use partition_hub::PartitionHub;
pub use partition_hub_source::PartitionHubSource;
