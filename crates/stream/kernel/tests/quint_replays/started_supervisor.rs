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

//! Waits until the stream supervisor of a system has started.

use std::sync::{
  atomic::{AtomicBool, Ordering},
  Arc,
};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  interpreter::GraphInterpreter, materializer::StreamMaterializer, stage::StageLogic,
};

use super::drive::drive_until;

/// Runs an empty island and waits for its start. `/system` starts the supervisor on a thread of its
/// own; from then on `run_until_idle` drives the supervisor and its islands on this thread.
pub(crate) fn await_supervisor(system: &mut ActorSystem, materializer: &StreamMaterializer) {
  let started = run_empty_island(materializer);
  assert!(drive_until(system, |_| started.load(Ordering::SeqCst)), "the stream supervisor starts");
}

/// Hands the supervisor an empty island, and returns the flag that the start of the island sets.
pub(crate) fn run_empty_island(materializer: &StreamMaterializer) -> Arc<AtomicBool> {
  let started = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&started);
  let mut stage = StageLogic::new(vec![], vec![]);
  stage.set_pre_start(move |cx| {
    flag.store(true, Ordering::SeqCst);
    cx.complete_stage();
    Ok(())
  });
  let island = materializer.materialize_interpreter(GraphInterpreter::new(vec![stage], vec![]), None);
  drop(island.expect("materialize the empty island"));
  started
}
