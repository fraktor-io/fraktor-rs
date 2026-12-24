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

//! `MergeHub` (`Hub.scala:42-459`): one consumer that gets the elements of every attached producer.
//!
//! The producers put their registrations, elements and ends into one queue. The source stage reads it
//! while its downstream asks, and sends new demand to the async callbacks of the producers.

mod draining_control;
mod draining_merge_hub;
mod hub_event;
mod hub_logic;
mod hub_queue;
mod hub_settings;
mod merge_hub;
mod merge_hub_sink;
mod producer_command;
mod producer_failed;
mod producer_logic;

pub use draining_control::DrainingControl;
pub use draining_merge_hub::DrainingMergeHub;
pub use merge_hub::MergeHub;
pub use merge_hub_sink::MergeHubSink;
pub use producer_failed::ProducerFailed;
