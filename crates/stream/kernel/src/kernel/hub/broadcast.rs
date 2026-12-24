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

//! `BroadcastHub` (`Hub.scala:463-993`): one producer whose elements reach every attached consumer.
//!
//! The sink stage owns the positions of its consumers and is told of their progress through its
//! async callback. The consumers read the buffered elements directly.

mod broadcast_hub;
mod broadcast_hub_source;
mod consumer_event;
mod consumer_logic;
mod consumer_wheel;
mod hub_consumer;
mod hub_event;
mod hub_logic;
mod hub_shared;
mod ring;

pub use broadcast_hub::BroadcastHub;
pub use broadcast_hub_source::BroadcastHubSource;
