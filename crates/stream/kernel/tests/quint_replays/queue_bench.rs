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

//! A source queue in a running stream, whose receiver does only what a spec says.

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::{GraphFragment, GraphStage},
  operators::{MapErrorStage, SourceStage},
  shape::{Inlet, Outlet},
  stage::{CreateContext, StageLogic},
};

use crate::{
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

/// A stage of a source queue as the source of a graph.
struct QueueGraph<S>(S);

impl<S: SourceStage> GraphStage for QueueGraph<S> {
  type Mat = S::Mat;
  type Shape = Outlet<u32>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _: Vec<usize>,
    outlets: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, S::Mat), StreamError> {
    self.0.create_logic_and_materialized_value(outlets[0], cx)
  }
}

/// How the stream ended for the receiver.
#[derive(Clone, Debug)]
pub(crate) enum End {
  Completed,
  Failed(StreamError),
  Left,
  Stopped,
}

/// A running stream between a source queue and a receiver. The queue itself belongs to the replay.
pub(crate) struct QueueBench {
  system: RestingSystem,
  receiver: PortUser,
  got: Arc<Mutex<Vec<u32>>>,
  failure: Arc<Mutex<Option<StreamError>>>,
  stopped: bool,
}

impl QueueBench {
  /// Starts the stream of `queue`, and returns what the stage materializes. An operator between the queue
  /// and the receiver records the elements and the failure.
  pub(crate) fn start<S>(threads: bool, queue: S) -> (Self, S::Mat)
  where
    S: SourceStage + 'static,
    S::Mat: Send,
  {
    let system = if threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
    let (receiver, got, failure) = (PortUser::default(), Arc::<Mutex<Vec<u32>>>::default(), Arc::default());
    let (elements, failures) = (got.clone(), Arc::<Mutex<Option<StreamError>>>::clone(&failure));
    let recorded = Flow::from_function(move |element: u32| {
      elements.lock().expect("elements").push(element);
      element
    })
    .via_stage(MapErrorStage::new(move |error| {
      *failures.lock().expect("failure") = Some(error.clone());
      None
    }));
    let sink =
      Sink::from_graph(GraphFragment::from_stage(receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0))));
    let source = Source::from_graph(GraphFragment::from_stage(QueueGraph(queue)));
    let mat = source.via(recorded).to(sink).run(&system.materializer).expect("a running stream");
    let mut bench = Self { system, receiver, got, failure, stopped: false };
    bench.rest();
    (bench, mat)
  }

  /// Returns once the stage has handled everything that the queue sent it.
  pub(crate) fn rest(&mut self) {
    self.system.rest();
  }

  pub(crate) fn receiver_acts(&mut self, act: Act) {
    self.receiver.act(act);
    self.rest();
  }

  /// Stops the materializer while the stream runs.
  pub(crate) fn stop(&mut self) {
    self.stopped = true;
    self.system.materializer.shutdown();
    self.rest();
  }

  pub(crate) fn got(&self) -> Vec<u32> {
    self.got.lock().expect("elements").clone()
  }

  /// How the stream ended, or `None` while it runs.
  pub(crate) fn end(&self) -> Option<End> {
    if self.stopped {
      return Some(End::Stopped);
    }
    self.receiver.sight().input_end.map(|end| match end {
      | "completed" => End::Completed,
      | "failed" => End::Failed(self.failure.lock().expect("failure").clone().expect("the cause of the failure")),
      | _ => End::Left,
    })
  }

  /// A run on threads says nothing about threads if they have done nothing.
  pub(crate) fn assert_ran_on(&self, threads: bool) {
    assert_eq!(self.system.pooled_runs() > 0, threads, "the actors run where the test wants them to");
  }
}
