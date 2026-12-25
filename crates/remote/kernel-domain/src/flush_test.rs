// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::OwedAcks;

#[test]
fn the_last_acknowledgement_ends_the_wait_for_a_system() {
  let two = OwedAcks::new(2);
  let one = two.after_ack().expect("one is left");
  assert_eq!(one.count(), 1);
  assert_eq!(one.after_ack(), None);
}

#[test]
fn an_acknowledgement_of_a_system_that_owes_none_ends_the_wait_for_it() {
  assert_eq!(OwedAcks::new(0).after_ack(), None);
}

#[test]
fn the_largest_number_counts_down() {
  assert_eq!(OwedAcks::new(u32::MAX).after_ack(), Some(OwedAcks::new(u32::MAX - 1)));
}
