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

//! A pub-sub topic, the commands it accepts and the statistics it reports.
//!
//! Mirrors the types of `org/apache/pekko/actor/typed/pubsub/Topic.scala`.

mod command;
mod stats;
mod topic_value;

pub use command::TopicCommand;
pub use stats::TopicStats;
pub use topic_value::Topic;
