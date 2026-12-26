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

use super::{PoolGate, PoolView, WorkerCounts, COUNT_MAX};

fn view(asleep: usize, signalled: usize, starting: usize, unspawned: usize) -> PoolView {
  PoolView::new(&WorkerCounts { asleep, signalled, starting, unspawned })
}

#[test]
fn a_view_keeps_each_count_and_flag_apart() {
  for counts in [[0, 0, 0, 0], [1, 2, 3, 4], [COUNT_MAX, 0, COUNT_MAX, 0], [0, COUNT_MAX, 0, COUNT_MAX]] {
    let shown = view(counts[0], counts[1], counts[2], counts[3]).looking().closed(true).surplus(false).full(true);

    let WorkerCounts { asleep, signalled, starting, unspawned } = shown.counts();
    assert_eq!([asleep, signalled, starting, unspawned], counts);
    assert!(shown.is_looking() && shown.is_closed() && !shown.is_surplus() && shown.is_full());
  }
}

#[test]
fn a_count_that_does_not_fit_never_keeps_a_submission_from_the_lock() {
  let more = COUNT_MAX + 1;

  assert!(view(more, 0, 0, 0).calls_for_worker(1));
  assert!(view(1, more, 0, 0).calls_for_worker(more + 1));
  assert!(view(0, 0, more, 1).calls_for_worker(more + 1));
  assert!(view(0, 0, 0, more).calls_for_worker(1));
}

#[test]
fn a_look_under_way_calls_every_submission() {
  assert!(!view(0, 0, 0, 0).calls_for_worker(1), "every worker runs");
  assert!(view(0, 0, 0, 0).looking().calls_for_worker(1), "one may be about to sleep");
}

#[test]
fn a_look_adds_its_note_to_what_the_gate_shows() {
  let gate = PoolGate::new(view(1, 2, 3, 4).closed(true).full(true));

  gate.note_look();

  let shown = gate.view();
  let WorkerCounts { asleep, signalled, starting, unspawned } = shown.counts();
  assert_eq!([asleep, signalled, starting, unspawned], [1, 2, 3, 4]);
  assert!(shown.is_looking() && shown.is_closed() && !shown.is_surplus() && shown.is_full());
}

#[test]
fn enough_workers_on_their_way_call_nobody() {
  assert!(!view(1, 1, 0, 0).calls_for_worker(1));
  assert!(view(1, 1, 0, 0).calls_for_worker(2));
  assert!(!view(0, 1, 1, 1).calls_for_worker(2));
  assert!(view(0, 1, 1, 1).calls_for_worker(3));
}
