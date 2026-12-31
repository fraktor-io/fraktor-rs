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

//! A materializer that runs its islands under the stream supervisor of a real actor system.

use std::sync::Arc;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  materializer::StreamMaterializer,
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::MatValue,
};

/// Starts the actor system `name` with a materializer bound to its stream supervisor.
pub(crate) fn started_system(name: &str) -> (ActorSystem, StreamMaterializer) {
  start(ActorSystem::new(name, Arc::new(ChannelBoundary::new())))
}

/// Starts an actor system that also knows the dispatchers `ids`.
pub(crate) fn started_system_with_dispatchers(name: &str, ids: &[&str]) -> (ActorSystem, StreamMaterializer) {
  let boundary = Arc::new(ChannelBoundary::new());
  let default = boundary.default_dispatcher_executor_factory().expect("default executor");
  let internal = boundary.internal_dispatcher_executor_factory().expect("internal executor");
  let known = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, default.clone(), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
  let dispatchers = ids.iter().fold(known, |table, id| table.with_executor(id, default.clone(), Throughput::new(5)));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  start(ActorSystem::with_setup(name, boundary, setup))
}

fn start(mut system: ActorSystem) -> (ActorSystem, StreamMaterializer) {
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  system.run_until_idle();
  (system, materializer)
}

struct Idle;

impl InHandler for Idle {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl OutHandler for Idle {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// The logic of a stage that neither pulls nor pushes.
pub(crate) fn idle_logic(ins: Vec<usize>, outs: Vec<usize>) -> StageLogic {
  let (inlets, outlets) = (ins.len(), outs.len());
  let mut logic = StageLogic::new(ins, outs);
  (0..inlets).for_each(|index| logic.set_in_handler(index, Box::new(Idle)));
  (0..outlets).for_each(|index| logic.set_out_handler(index, Box::new(Idle)));
  logic
}

/// The factory of a stage that does nothing and materializes to `value`.
pub(crate) fn idle_stage<M: Clone + Send + Sync + 'static>(
  value: M,
) -> impl Fn(Vec<usize>, Vec<usize>, &CreateContext<'_>) -> Result<(StageLogic, MatValue), StreamError> + Send + Sync {
  move |ins, outs, _| Ok((idle_logic(ins, outs), MatValue::new(value.clone())))
}
