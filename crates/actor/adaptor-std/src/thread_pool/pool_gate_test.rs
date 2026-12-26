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

use super::{super::fork_join_decision::calls_for_worker, PoolGate, PoolView};

/// The largest count that the gate can show.
const MOST: usize = 0x7fff;

const NO_FLAG: PoolView = PoolView {
  asleep: 0,
  signalled: 0,
  starting: 0,
  unspawned: 0,
  looking: false,
  closed: false,
  surplus: false,
  full: false,
};

const fn counts(asleep: usize, signalled: usize, starting: usize, unspawned: usize) -> PoolView {
  PoolView { asleep, signalled, starting, unspawned, ..NO_FLAG }
}

/// What the gate shows of `view`: the counts, then the flags.
fn shown(view: &PoolView) -> ([usize; 4], [bool; 4]) {
  let PoolView { asleep, signalled, starting, unspawned, looking, closed, surplus, full } = PoolGate::new(view).view();
  ([asleep, signalled, starting, unspawned], [looking, closed, surplus, full])
}

fn calls(view: &PoolView, waiting: usize) -> bool {
  calls_for_worker(&PoolGate::new(view).view(), waiting)
}

#[test]
fn a_gate_keeps_each_count_and_flag_apart() {
  for [asleep, signalled, starting, unspawned] in [[0, 0, 0, 0], [1, 2, 3, 4], [MOST, 0, MOST, 0], [0, MOST, 0, MOST]] {
    let view = PoolView { looking: true, closed: true, full: true, ..counts(asleep, signalled, starting, unspawned) };

    assert_eq!(shown(&view), ([asleep, signalled, starting, unspawned], [true, true, false, true]));
  }
  assert_eq!(shown(&PoolView { surplus: true, ..NO_FLAG }), ([0; 4], [false, false, true, false]));
}

#[test]
fn a_count_that_does_not_fit_never_keeps_a_submission_from_the_lock() {
  let more = MOST + 1;

  assert!(calls(&counts(more, 0, 0, 0), 1));
  assert!(calls(&counts(1, more, 0, 0), more + 1));
  assert!(calls(&counts(0, 0, more, 1), more + 1));
  assert!(calls(&counts(0, 0, 0, more), 1));
  assert_eq!(shown(&counts(more, usize::MAX, more, usize::MAX)), ([MOST; 4], [false; 4]));
}

#[test]
fn a_look_under_way_calls_every_submission() {
  assert!(!calls(&NO_FLAG, 1), "every worker runs");
  assert!(calls(&PoolView { looking: true, ..NO_FLAG }, 1), "one may be about to sleep");
}

#[test]
fn a_look_adds_its_note_to_what_the_gate_shows() {
  let gate = PoolGate::new(&PoolView { closed: true, full: true, ..counts(1, 2, 3, 4) });

  gate.note_look();

  assert_eq!(shown(&gate.view()), ([1, 2, 3, 4], [true, true, false, true]));
}

#[test]
fn enough_workers_on_their_way_call_nobody() {
  assert!(!calls(&counts(1, 1, 0, 0), 1));
  assert!(calls(&counts(1, 1, 0, 0), 2));
  assert!(!calls(&counts(0, 1, 1, 1), 2));
  assert!(calls(&counts(0, 1, 1, 1), 3));
}
