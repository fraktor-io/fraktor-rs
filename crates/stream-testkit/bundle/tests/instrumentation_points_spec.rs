// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2024 Apache Software Foundation
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Rust alternative test for `stream-tests/.../impl/fusing/InstrumentationPointsSpec.scala`
//! (#1886).
//!
//! Pekko checks the JVM bytecode method `GraphInterpreter.processPush(Connection)` for
//! OpenTelemetry Java agent advice. In Rust, this test verifies the equivalent `GraphInterpreter`
//! push instrumentation hook fires once per delivered push on both queued and chased paths.

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_testkit::testkit::graph::GraphInterpreterSpecKit;

struct IdentityIn;
impl InHandler for IdentityIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let v = cx.grab::<i32>(InletId::new(0))?;
    cx.push(OutletId::new(0), v).map_err(|_| StreamError::from_message("push failed"))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error);
    Ok(())
  }
}

struct IdentityOut;
impl OutHandler for IdentityOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("pull failed"))
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(InletId::new(0), cause);
    Ok(())
  }
}

#[test]
fn process_push_instrumentation_hook_observes_every_push_delivery() {
  for chase_limit in [0_u32, 16_u32] {
    let mut id = StageLogic::new(vec![0], vec![1]);
    id.set_in_handler(0, Box::new(IdentityIn));
    id.set_out_handler(0, Box::new(IdentityOut));
    let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![id]);
    kit = kit.with_chase_limit(chase_limit);
    let observed = Arc::new(Mutex::new(Vec::<usize>::new()));
    let obs_clone = observed.clone();
    kit.interpreter_mut().set_push_instrumentation_hook(move |conn_id| {
      obs_clone.lock().unwrap().push(conn_id);
    });

    kit.request_downstream(2, 16);
    kit.push_upstream(0, 42_i32, 16);
    assert_eq!(*observed.lock().unwrap(), vec![0, 1], "chase_limit={chase_limit}");
  }
}
