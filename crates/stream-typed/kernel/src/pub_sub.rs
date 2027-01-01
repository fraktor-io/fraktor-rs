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
//! # extern crate fraktor_actor;
//! use fraktor_actor_typed_kernel::{actor_ref::ActorRef, pubsub::topic::TopicCommand};
//! use fraktor_stream_kernel::kernel::{dsl::{Sink, Source}, operators::OverflowStrategy};
//! use fraktor_stream_typed_kernel::pub_sub::PubSub;
//!
//! fn connect(topic: ActorRef<TopicCommand<String>>) {
//!   let source: Source<String> = PubSub::source(topic.clone(), 100, OverflowStrategy::Fail);
//!   let sink: Sink<String, _> = PubSub::sink(topic);
//! }
//! ```

mod pub_sub_impl;

/// Connects streams to a typed topic (Pekko `PubSub.scala`).
pub struct PubSub;
