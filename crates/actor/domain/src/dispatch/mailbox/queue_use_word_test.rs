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

use super::QueueUseWord;

/// Words around both ends of the count, open and released.
fn words() -> impl Iterator<Item = QueueUseWord> {
  (0..9).chain(u32::MAX - 8..=u32::MAX).map(QueueUseWord::from_raw)
}

#[test]
fn a_new_word_has_its_queue_and_nobody_inside() {
  let word = QueueUseWord::new();

  assert_eq!(word.uses(), 0);
  assert!(!word.is_over());
  assert_eq!(word, QueueUseWord::default());
}

#[test]
fn a_caller_that_enters_and_leaves_changes_nothing() {
  for word in words() {
    if let Some(entered) = word.entered() {
      assert_eq!(entered.uses(), word.uses() + 1);
      assert!(!entered.is_over());
      assert_eq!(entered.left(), word);
    }
  }
}

#[test]
fn nobody_enters_a_queue_that_is_gone() {
  let over = QueueUseWord::new().released();

  assert!(over.is_over());
  assert_eq!(over.entered(), None);
  assert_eq!(over.left(), over);
  assert_eq!(over.released(), over);
}

#[test]
fn the_last_caller_out_of_a_released_queue_ends_it() {
  let inside = QueueUseWord::new().entered().and_then(QueueUseWord::entered).expect("the queue is there");
  let released = inside.released();

  assert_eq!(released.uses(), 2);
  assert!(released.entered().is_some(), "the queue itself may call its mailbox");
  assert!(!released.is_over());
  assert!(!released.left().is_over());
  assert!(released.left().left().is_over());
}

#[test]
fn a_full_count_takes_nobody() {
  assert_eq!(QueueUseWord::from_raw(u32::MAX).entered(), None);
  assert_eq!(QueueUseWord::from_raw(u32::MAX - 1).entered(), None);
  assert!(QueueUseWord::from_raw(u32::MAX - 2).entered().is_some());
}
