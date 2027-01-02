// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A sink whose publisher serves several subscribers
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:45-246`).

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
