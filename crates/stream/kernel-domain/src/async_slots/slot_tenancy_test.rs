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

use super::SlotTenancy;

#[test]
fn slot_admits_only_the_latest_lease_while_it_is_occupied() {
  let unused = SlotTenancy::new();
  assert!(!unused.admits(unused.generation()), "never leased");
  let leased = unused.lease();
  assert_eq!(leased.generation(), 1);
  assert!(!leased.admits(1), "leased, but not occupied");
  let first = leased.occupy();
  assert_eq!([0, 1, 2, u64::MAX].map(|generation| first.admits(generation)), [false, true, false, false]);
  assert!(!first.vacate().admits(1), "the element has left");
  let second = first.vacate().lease().occupy();
  assert!(!second.admits(1), "the lease of an earlier element");
  assert!(second.admits(2));
}

#[test]
fn slot_generation_wraps_after_the_last_one() {
  let last = SlotTenancy { generation: u64::MAX, occupied: true };
  assert!(last.admits(u64::MAX));
  let next = last.vacate().lease().occupy();
  assert_eq!(next.generation(), 0);
  assert!(next.admits(0));
  assert!(!next.admits(u64::MAX));
}
