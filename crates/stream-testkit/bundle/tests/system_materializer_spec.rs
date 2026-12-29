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

//! Port of `stream-tests/.../SystemMaterializerSpec.scala` (#1888, GAP-SAI-001 #1881).

extern crate fraktor_actor;

use std::{
  sync::Arc,
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  graph_ops::GraphFragment,
  materializer::{SystemMaterializer, SystemMaterializerId},
  traversal::Keep,
};
use fraktor_stream_testkit::testkit::{graph::GraphSeqSink, TestSink};

use super::{stream_system::StreamSystem, stream_test_kit_spec::dilated};

/// `SystemMaterializerSpec.scala:39-42`: the actor system alone is enough to run a stream.
#[test]
fn is_provided_when_an_actor_system_is_in_scope() {
  let mut system = StreamSystem::start();
  let materializer = SystemMaterializer::get(system.actors());
  let seq = Sink::from_graph(GraphFragment::from_stage(GraphSeqSink::new()));
  let result =
    Source::from_vec(vec![1, 2, 3]).to_mat(seq, Keep::right).run(materializer.materializer()).expect("the stream runs");

  let deadline = Instant::now() + dilated(Duration::from_secs(3));
  while result.terminal().is_none() {
    assert!(Instant::now() < deadline, "the stream does not complete");
    thread::sleep(dilated(Duration::from_millis(2)));
  }
  assert_eq!(result.terminal(), Some(Ok(())));
  assert_eq!(result.elements(), [1, 2, 3]);
}

/// `SystemMaterializerSpec.scala:51-53`.
#[test]
fn is_eagerly_started_on_system_startup() {
  let system = ActorSystem::new("SystemMaterializerEagerStartupSpec", Arc::new(ChannelBoundary::new()));
  assert!(system.has_extension(&SystemMaterializerId));
}

#[test]
fn default_system_materializer_runs_streams_and_derives_additional_instances() {
  let sys_mat = StreamSystem::start();
  assert!(!sys_mat.is_shutdown());
  let probe = Source::single(42).run_with(&TestSink::probe(), &sys_mat).expect("the stream runs");
  probe.request(1);
  probe.expect_next(42);
  probe.expect_complete();

  let derived = sys_mat.with_attributes(Attributes::name("additional"));
  assert_eq!(derived.default_attributes().name_lifted().as_deref(), Some("additional"));
}
