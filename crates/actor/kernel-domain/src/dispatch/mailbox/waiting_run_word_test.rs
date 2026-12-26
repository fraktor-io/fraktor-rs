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

use super::WaitingRunWord;

/// Every state a mailbox can be in.
fn states() -> [WaitingRunWord; 4] {
  [0, 1, 2, 3].map(WaitingRunWord::from_raw)
}

#[test]
fn a_new_word_holds_nothing() {
  let word = WaitingRunWord::new();

  assert!(!word.is_waiting());
  assert!(!word.is_in_table());
  assert_eq!(word, WaitingRunWord::default());
}

#[test]
fn a_run_that_was_left_waits_until_it_is_taken() {
  for word in states() {
    assert!(word.left().is_waiting());
    assert!(!word.left().taken().is_waiting());
    assert!(!word.taken().is_waiting());
  }
}

#[test]
fn leaving_and_taking_a_run_keep_the_actor_where_it_is() {
  for word in states() {
    assert_eq!(word.left().is_in_table(), word.is_in_table());
    assert_eq!(word.taken().is_in_table(), word.is_in_table());
  }
}

#[test]
fn coming_into_the_table_keeps_the_run() {
  for word in states() {
    assert!(word.enter_table().is_in_table());
    assert_eq!(word.enter_table().is_waiting(), word.is_waiting());
    assert_eq!(word.enter_table().enter_table(), word.enter_table());
  }
}
