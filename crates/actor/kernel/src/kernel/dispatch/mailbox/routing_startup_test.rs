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

//! Unit tests for the lock-free [`RoutingStartup`] state.

use std::panic;

use super::RoutingStartup;

#[test]
fn starts_open_and_rejects_buffering() {
  let routing = RoutingStartup::open();
  assert!(routing.is_open());
  assert_eq!(routing.snapshot_if_idle(), None);
  assert_eq!(routing.try_while_buffering(7_u32, |v| v + 1), Err(7));
}

#[test]
fn buffering_blocks_cutover_while_in_flight_or_after_enqueue() {
  let routing = RoutingStartup::open();
  routing.begin_buffering();
  assert!(!routing.is_open());

  let snap = routing.snapshot_if_idle().expect("idle while buffering");
  assert_eq!(snap, 0);

  let inner = routing
    .try_while_buffering(10_u32, |v| {
      assert_eq!(routing.snapshot_if_idle(), None, "in-flight sender prevents idle snapshot");
      assert!(!routing.try_open_at(snap), "in-flight sender prevents cutover");
      v * 2
    })
    .expect("still buffering");
  assert_eq!(inner, 20);
  assert!(!routing.try_open_at(snap), "completed enqueue invalidates older snapshot");

  let next = routing.snapshot_if_idle().expect("idle again");
  assert_eq!(next, 1);
  routing.note_enqueue();
  assert!(!routing.try_open_at(next), "note_enqueue invalidates snapshot");

  let latest = routing.snapshot_if_idle().expect("idle after note_enqueue");
  assert_eq!(latest, 2);
  assert!(routing.try_open_at(latest));
  assert!(routing.is_open());
  assert!(!routing.try_open_at(latest), "open is monotonic");
  assert_eq!(routing.try_while_buffering(3_u32, |v| v), Err(3));
}

#[test]
fn unwind_inside_buffering_releases_in_flight_count() {
  let routing = RoutingStartup::open();
  routing.begin_buffering();
  let before = routing.snapshot_if_idle().unwrap();

  let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| {
    let _ = routing.try_while_buffering((), |()| panic!("boom"));
  }));
  assert!(unwound.is_err());
  assert!(!routing.try_open_at(before));

  let after = routing.snapshot_if_idle().expect("in-flight count restored after unwind");
  assert_eq!(after, before + 1);
  assert!(routing.try_open_at(after));
}
