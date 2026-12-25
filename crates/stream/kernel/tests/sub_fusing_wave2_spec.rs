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

//! Integration specs for Stream Wave 2 (#2788):
//! `SubFusingActorMaterializer`, `RegisterShell`, `shortCircuitBuffer`, sender-side
//! `OnNextBatch` / `BoundaryEvent` mailbox protocol, and two-tier `shellEventLimit`.

extern crate fraktor_actor;

use std::sync::{
  atomic::{AtomicBool, Ordering},
  Arc,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  fusing::GraphInterpreterShell, interpreter::GraphInterpreter, materializer::StreamMaterializer, stage::StageLogic,
  stage_actor::StreamSupervisor,
};
use fraktor_stream_kernel_domain::{
  boundary::{OutputBatchFlushKind, OutputBatchPolicy},
  interpreter::ShellEventBudget,
};

#[test]
fn sub_fusing_materializer_fuses_child_shell_into_hosting_actor() {
  let mut system = ActorSystem::new("SubFusingWave2Spec", Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);

  let sub_mat_seen = Arc::new(AtomicBool::new(false));
  let sub_shell_ran = Arc::new(AtomicBool::new(false));
  let sub_mat_flag = sub_mat_seen.clone();
  let sub_shell_flag = sub_shell_ran.clone();

  let mut parent = StageLogic::new(vec![], vec![]);
  parent.set_pre_start(move |cx| {
    if let Some(sub_mat) = cx.sub_fusing_materializer() {
      sub_mat_flag.store(true, Ordering::SeqCst);
      let mut child = StageLogic::new(vec![], vec![]);
      let ran = sub_shell_flag.clone();
      child.set_pre_start(move |child_cx| {
        ran.store(true, Ordering::SeqCst);
        child_cx.complete_stage();
        Ok(())
      });
      let child_interp = GraphInterpreter::new(vec![child], vec![]);
      let _host = sub_mat.materialize_interpreter(child_interp, None)?;
    }
    cx.complete_stage();
    Ok(())
  });

  let interpreter = GraphInterpreter::new(vec![parent], vec![]);
  let _actor_ref = materializer.materialize_interpreter(interpreter, None).expect("materialize parent");
  system.run_until_idle();
  assert!(sub_mat_seen.load(Ordering::SeqCst), "stage must receive SubFusingActorMaterializer");
  assert!(sub_shell_ran.load(Ordering::SeqCst), "subfused child shell must run inside hosting actor");
}

#[test]
fn two_tier_shell_event_limit_and_output_batch_policy_invariants() {
  let shell = GraphInterpreterShell::new(1, "tier-shell").with_input_buffer_max(4);
  assert_eq!(shell.shell_event_limit(), 64);
  assert_eq!(ShellEventBudget::interpreter_limit(1000, shell.shell_event_limit()), 64);
  assert_eq!(ShellEventBudget::remaining_actor_quota(1000, 64, 0), 936);
  assert!(!ShellEventBudget::should_yield_turn(936));
  assert!(ShellEventBudget::should_yield_turn(0));

  assert!(OutputBatchPolicy::flush_kind(0) == OutputBatchFlushKind::None);
  assert!(OutputBatchPolicy::flush_kind(1) == OutputBatchFlushKind::Single);
  assert!(OutputBatchPolicy::flush_kind(2) == OutputBatchFlushKind::Batch);
  assert!(!OutputBatchPolicy::needs_flush_before_enqueue(1023));
  assert!(OutputBatchPolicy::needs_flush_before_enqueue(1024));
  assert_eq!(OutputBatchPolicy::next_len_after_enqueue(1024), 1);
}
