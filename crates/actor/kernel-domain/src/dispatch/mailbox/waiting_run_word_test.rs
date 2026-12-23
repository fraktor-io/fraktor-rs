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

use alloc::vec::Vec;

use super::WaitingRunWord;

fn in_table() -> WaitingRunWord {
  WaitingRunWord::new().enter_table()
}

#[test]
fn a_new_word_holds_nothing() {
  let word = WaitingRunWord::new();

  assert!(!word.is_waiting());
  assert!(!word.is_in_table());
  assert_eq!(word, WaitingRunWord::default());
}

#[test]
fn a_run_waits_only_once_its_actor_is_in_the_table() {
  assert_eq!(WaitingRunWord::new().leave(), None);
  assert_eq!(WaitingRunWord::new().draw().leave(), None);
  assert!(in_table().leave().is_some_and(WaitingRunWord::is_waiting));
}

#[test]
fn a_waiting_run_is_named_by_the_only_word_it_waits_in() {
  let waiting = in_table().draw().leave().expect("the actor is in the table");

  assert_eq!(waiting, WaitingRunWord::waiting(waiting.number()));
  assert_ne!(waiting, WaitingRunWord::waiting(in_table().draw().number()));
}

#[test]
fn a_taken_run_waits_no_more_and_keeps_its_number() {
  let waiting = in_table().leave().expect("the actor is in the table");
  let taken = waiting.taken();

  assert!(!taken.is_waiting());
  assert!(taken.is_in_table());
  assert_eq!(taken.number(), waiting.number());
}

#[test]
fn a_mailbox_never_gives_a_number_twice() {
  let mut word = in_table();
  let mut seen = Vec::new();
  for round in 0..6 {
    word = if round % 2 == 0 { word.draw() } else { word.leave().expect("the actor is in the table") };
    assert!(!seen.contains(&word.number()), "round {round}");
    seen.push(word.number());
    word = word.taken();
  }
}

#[test]
fn coming_into_the_table_keeps_the_number() {
  let drawn = WaitingRunWord::new().draw();

  assert_eq!(drawn.enter_table().number(), drawn.number());
  assert_eq!(drawn.enter_table().enter_table(), drawn.enter_table());
}
