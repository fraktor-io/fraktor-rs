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

//! Sources and sinks for typed publish-subscribe topics.
//!
//! ```
//! use fraktor_actor_typed::{actor_ref::ActorRef, pubsub::topic::TopicCommand};
//! use fraktor_stream_kernel::kernel::operators::OverflowStrategy;
//! use fraktor_stream_typed::pub_sub::PubSub;
//!
//! fn connect(topic: ActorRef<TopicCommand<String>>) {
//!   let source = PubSub::source(topic.clone(), 100, OverflowStrategy::Fail);
//!   let sink = PubSub::sink(topic);
//! }
//! ```

#[expect(clippy::module_inception, reason = "the leaf module is named after its public type PubSub")]
mod pub_sub;
mod topic_sink;
mod topic_source;

pub use pub_sub::PubSub;
pub use topic_sink::TopicSink;
pub use topic_source::TopicSource;
