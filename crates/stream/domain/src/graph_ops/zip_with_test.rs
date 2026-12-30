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

use super::ZipInputs;

fn with_waiting(ports: u8, waiting: u8) -> ZipInputs {
  (0..waiting).fold(ZipInputs::new(ports), |inputs, _| inputs.on_push())
}

#[test]
fn is_ready_only_with_a_demand_and_every_element() {
  for ports in 2..=22 {
    for waiting in 0..=ports {
      let inputs = with_waiting(ports, waiting);
      assert!(!inputs.is_ready(), "{waiting} of {ports} without a demand");
      assert_eq!(inputs.on_pull().is_ready(), waiting == ports, "{waiting} of {ports}");
    }
  }
}

#[test]
fn a_result_takes_the_demand_and_a_dropped_one_leaves_it() {
  let ready = with_waiting(2, 2).on_pull();
  assert_eq!(ready.on_emitted(), Some(ZipInputs::new(2)));
  assert_eq!(ready.on_dropped(), Some(ZipInputs::new(2).on_pull()));
}

#[test]
fn completes_with_an_input_that_has_no_element() {
  assert_eq!(with_waiting(2, 1).on_upstream_finish(false), None);
}

#[test]
fn completes_behind_the_last_elements() {
  let closing = with_waiting(2, 1).on_upstream_finish(true).expect("an element still waits");
  let ready = closing.on_push().on_pull();
  assert!(ready.is_ready());
  assert_eq!(ready.on_emitted(), None);
  assert_eq!(ready.on_dropped(), None);
}
