// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/RunnableGraphSpec.scala` (#1888).
//!
//! The conversions between the Scala and the Java DSL (`:37-45`) are not ported: Rust has one DSL.

extern crate fraktor_actor;

use std::sync::Arc;

use fraktor_stream_kernel::kernel::{
  attributes::{AsyncBoundaryAttribute, Attributes, NameAttribute},
  boundary::CancellingSubscriber,
  dsl::{RunnableGraph, Sink, Source},
  traversal::Keep,
};

use super::stream_system::StreamSystem;

/// A RunnableGraph must: suitably override attribute handling methods (`RunnableGraphSpec.scala:26-35`).
#[test]
fn suitably_override_attribute_handling_methods() {
  let graph = Source::<i32>::from_vec(Vec::new())
    .to(Sink::ignore())
    .async_boundary()
    .add_attributes(Attributes::none())
    .named("useless");

  assert_eq!(graph.attributes().get::<NameAttribute>(), Some(&NameAttribute::new("useless")));
  assert_eq!(graph.attributes().get::<AsyncBoundaryAttribute>(), Some(&AsyncBoundaryAttribute));
}

#[test]
fn runnable_graph_attribute_operations_preserve_type_and_mat_value() {
  let mat = StreamSystem::start();
  let graph: RunnableGraph<i32> = Source::single(10)
    .to_mat(Sink::from_subscriber_factory(|| (Arc::new(CancellingSubscriber::new()), 10)), Keep::right)
    .with_attributes(Attributes::name("g1"))
    .add_attributes(Attributes::name("g2"))
    .named("g3")
    .async_boundary()
    .map_materialized_value(|v| v * 3);

  assert_eq!(graph.attributes().name_lifted().as_deref(), Some("g1-g2-g3"));
  assert!(graph.attributes().is_async());
  assert_eq!(graph.run(&mat).expect("the stream runs"), 30);
}
