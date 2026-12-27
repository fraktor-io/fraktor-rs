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

use super::TimerNumbers;

#[test]
fn a_new_number_follows_the_booked_ones() {
  let mut numbers = TimerNumbers::new();
  assert_eq!(numbers, TimerNumbers::default());
  assert_eq!([numbers.book(None), numbers.book(None), numbers.book(None)], [Some(0), Some(1), Some(2)]);
}

#[test]
fn a_key_with_a_timer_keeps_its_number() {
  let mut numbers = TimerNumbers::new();
  assert_eq!(numbers.book(None), Some(0));
  assert_eq!(numbers.book(Some(0)), Some(0));
  assert_eq!(numbers.book(None), Some(1), "the replacement took no number");
}

#[test]
fn numbers_that_were_given_back_come_before_new_ones() {
  let mut numbers = TimerNumbers::new();
  for number in 0..4 {
    assert_eq!(numbers.book(None), Some(number));
  }
  numbers.release(0);
  numbers.release(2);
  assert_eq!(numbers.book(None), Some(2));
  numbers.release(3);
  assert_eq!([numbers.book(None), numbers.book(None), numbers.book(None)], [Some(3), Some(0), Some(4)]);
}
