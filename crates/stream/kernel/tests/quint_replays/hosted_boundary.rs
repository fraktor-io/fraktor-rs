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

//! A real stream of two islands, whose turns a test takes one at a time.

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute, SyncProcessingLimitAttribute},
  graph_ops::{GraphDsl, GraphFragment},
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
};

use super::{
  boundary_stages::{command, Command, CommandedSink, CommandedSource, Shared},
  step_executor::StepExecutor,
};

const SOURCE: &str = "stream-test.source-dispatcher";
const SINK: &str = "stream-test.sink-dispatcher";

/// A stream of two islands, hosted by a `StreamMaterializer`, each on a dispatcher of its own.
pub(crate) struct HostedBoundary {
  system: ActorSystem,
  _materializer: StreamMaterializer,
  source: StepExecutor,
  pub(crate) sink: StepExecutor,
  pub(crate) shared: Shared,
}

impl HostedBoundary {
  pub(crate) fn start(sync_processing_limit: u32, eager: bool) -> Self {
    let (source, sink, shared) = (StepExecutor::default(), StepExecutor::default(), Shared::default());
    let system = StepExecutor::system("HostedBoundary", &[(SOURCE, &source), (SINK, &sink)]);
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    let limit = Attributes::from_attribute(SyncProcessingLimitAttribute::new(sync_processing_limit));
    let on_sink = limit.and(&Attributes::from_attribute(DispatcherAttribute::new(SINK)));
    let materializer = StreamMaterializer::from_attributes(on_sink).with_supervisor(&supervisor);
    let mut graph = GraphDsl::new();
    let island = GraphFragment::from_stage(CommandedSource(shared.clone()))
      .async_boundary()
      .add_attributes(Attributes::from_attribute(DispatcherAttribute::new(SOURCE)));
    let (outlet, value) = island.add_to(&mut graph).expect("source island");
    graph.discard(value).expect("discard the source value");
    let inlet = graph.add(CommandedSink { shared: shared.clone(), eager });
    graph.connect(outlet, inlet).expect("cross-island edge");
    materializer.materialize_graph(&graph.build_closed().expect("closed graph")).expect("materialize");
    let mut hosted = Self { system, _materializer: materializer, source, sink, shared };
    StepExecutor::await_runs(&mut hosted.system, &[&hosted.source, &hosted.sink]);
    hosted.settle();
    hosted
  }

  /// Runs both islands until neither has a message left.
  pub(crate) fn settle(&mut self) {
    self.system.run_until_idle();
    while self.source.step() || self.sink.step() {
      self.system.run_until_idle();
    }
  }

  /// Emits in one turn of the source. The sink's messages stay in its mailbox.
  pub(crate) fn emit(&mut self, count: usize) {
    command(&self.shared, Command::Emit(count));
    self.source.settle(&mut self.system);
  }

  pub(crate) fn sent(&self) -> u32 {
    self.shared.lock().unwrap().sent
  }

  pub(crate) fn cancelled(&self) -> bool {
    self.shared.lock().unwrap().cancelled
  }

  pub(crate) fn delivered(&self) -> usize {
    self.shared.lock().unwrap().delivered.len()
  }
}

impl Drop for HostedBoundary {
  fn drop(&mut self) {
    StepExecutor::end(&mut self.system, &[&self.source, &self.sink]);
  }
}
