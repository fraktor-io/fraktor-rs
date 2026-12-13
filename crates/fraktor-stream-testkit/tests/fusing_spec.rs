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

//! Port of `stream-tests/.../FusingSpec.scala` (#1888).

extern crate fraktor_actor;

use core::cell::Cell;

use fraktor_stream_kernel::kernel::{
  boundary::SendBox,
  fusing::{ActorGraphInterpreter, GraphInterpreterShell},
  traversal::IslandTracking,
};

#[test]
fn same_island_stages_fuse_while_async_boundaries_create_cross_island_wires() {
  let mut tracking = IslandTracking::new();
  let s0 = tracking.wire_in().unwrap();
  assert_eq!(s0, 0);
  assert!(tracking.wire_out_is_fused(0).unwrap());

  tracking.enter_island(1);
  let child_slot = tracking.wire_in().unwrap();
  assert_eq!(child_slot, 0);
  assert!(!tracking.wire_out_is_fused(0).unwrap());
  assert!(tracking.wire_out_is_fused(1).unwrap());
  let _ = tracking.exit_island().unwrap();

  let s1 = tracking.wire_in().unwrap();
  assert_eq!(s1, 1);
}

#[test]
fn boundary_batch_delivery_respects_demand_and_stops_on_failure() {
  let mut actor = ActorGraphInterpreter::new("disp-a", 4, GraphInterpreterShell::new(1, "island-a"));
  actor.receive_batch(vec![10, 20, 30], 2);
  assert_eq!(actor.deliver_from_batch(), Some(10));
  assert_eq!(actor.deliver_from_batch(), Some(20));
  assert_eq!(actor.deliver_from_batch(), None);
  assert_eq!(actor.batch_buffered_len(), 1);
  actor.fail_batch_boundary();
  assert!(actor.is_batch_failed());
  assert_eq!(actor.deliver_from_batch(), None);
  assert_eq!(actor.delivered_from_batch(), &[10, 20]);
}

#[test]
fn sync_processing_limit_one_yields_with_resume_and_continues() {
  let mut actor = ActorGraphInterpreter::new("disp-b", 1, GraphInterpreterShell::new(1, "island-b"));
  actor.enqueue_short_circuit(1);
  assert_eq!(actor.current_limit(), 0);
  actor.enqueue_short_circuit(2);
  assert!(actor.is_resume_pending());
  actor.handle_resume();
  assert!(!actor.is_resume_pending());
  assert_eq!(actor.short_circuit_len(), 0);
  assert_eq!(actor.current_limit(), 0);
}

#[test]
fn non_sync_element_crosses_async_boundary_via_send_box() {
  fn require_send_sync<T: Send + Sync>(_: &T) {}
  let payload = SendBox::new(Cell::new(123u32));
  require_send_sync(&payload);
  assert!(payload.is_present());
  let taken = payload.take().unwrap();
  assert_eq!(taken.get(), 123);
  assert!(!payload.is_present());
}
