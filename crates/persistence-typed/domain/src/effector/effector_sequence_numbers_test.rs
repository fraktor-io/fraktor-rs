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

use super::EffectorSequenceNumbers;
use crate::effector::EffectorLifecycle::{
  self, HandlingCommands, PersistingEvents, ReplayingEvents, ReplayingSnapshot, RequestingRecoveryPermit, Stopped,
  StoringSnapshot,
};

const OTHER_PHASES: [EffectorLifecycle; 7] = [
  RequestingRecoveryPermit,
  ReplayingSnapshot,
  ReplayingEvents,
  PersistingEvents,
  StoringSnapshot,
  Stopped { reached_running: false },
  Stopped { reached_running: true },
];

#[test]
fn only_handling_commands_gives_the_handlers_the_number_of_the_state() {
  let unread = EffectorSequenceNumbers::initial();
  let empty = EffectorSequenceNumbers::at(0);
  let refused = EffectorSequenceNumbers::at(3).with_current(u64::MAX);
  for numbers in [unread, empty, refused] {
    for phase in OTHER_PHASES {
      assert_eq!(numbers.settled(phase), numbers, "{phase:?}");
    }
    assert_eq!(numbers.settled(HandlingCommands), EffectorSequenceNumbers::at(numbers.state()));
  }
}

#[test]
fn an_empty_journal_has_a_number_and_an_unread_one_has_none() {
  assert_eq!(EffectorSequenceNumbers::initial().current(), None);
  assert_eq!(EffectorSequenceNumbers::at(0).recovered(0).current(), Some(0));
}

#[test]
fn only_a_replayed_event_that_the_adapter_drops_keeps_the_numbers() {
  for before in [EffectorSequenceNumbers::at(0), EffectorSequenceNumbers::at(3)] {
    for sequence_nr in [1, 4, u64::MAX] {
      assert_eq!(before.replayed(sequence_nr, Some(0)), before);
      for adapted_events in [Some(1), Some(2), Some(usize::MAX), None] {
        assert_eq!(before.replayed(sequence_nr, adapted_events), EffectorSequenceNumbers::at(sequence_nr));
      }
    }
  }
}

#[test]
fn a_refused_event_moves_only_the_number_that_the_handlers_read() {
  let numbers = EffectorSequenceNumbers::at(3).with_current(4);
  assert_eq!((numbers.state(), numbers.current()), (3, Some(4)));
}

#[test]
fn the_journal_never_lowers_the_number_of_the_state() {
  let numbers = EffectorSequenceNumbers::at(3).with_current(5);
  for (confirmed, state) in [(0, 3), (3, 3), (4, 4), (u64::MAX, u64::MAX)] {
    let after = numbers.confirmed(confirmed);
    assert_eq!((after.state(), after.current()), (state, Some(5)));
    assert_eq!(numbers.recovered(confirmed), EffectorSequenceNumbers::at(state));
  }
}
