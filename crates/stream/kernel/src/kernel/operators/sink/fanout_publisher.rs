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

//! A sink whose publisher serves several subscribers (`FanoutPublisherBridgeStage.scala:45-246`).

mod end_of_stream;
mod fanout_publisher_bridge_publisher;
mod fanout_publisher_bridge_stage;
mod fanout_publisher_bridge_subscription;
mod pending_subscribers;
mod reader;
mod readers;
mod stage_input;
mod subscriber_management;

pub(crate) use fanout_publisher_bridge_stage::FanoutPublisherBridgeStage;
