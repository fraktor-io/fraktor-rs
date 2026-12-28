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

//! Routing outcomes for absent destinations, individual routees and groups.

use super::{SelectedRouteeShape, SelectedRouteeVerdict};

#[test]
fn missing_destinations_go_to_dead_letters() {
  for shape in [
    SelectedRouteeShape::Absent,
    SelectedRouteeShape::Borrowed { is_no_routee: true },
    SelectedRouteeShape::Owned { is_no_routee: true },
  ] {
    let verdict = SelectedRouteeVerdict::classify(shape);
    assert_eq!(verdict, SelectedRouteeVerdict::DeadLetters);
    assert!(verdict.is_no_routee());
  }
}

#[test]
fn concrete_destinations_receive_the_message_regardless_of_ownership() {
  for shape in
    [SelectedRouteeShape::Borrowed { is_no_routee: false }, SelectedRouteeShape::Owned { is_no_routee: false }]
  {
    let verdict = SelectedRouteeVerdict::classify(shape);
    assert_eq!(verdict, SelectedRouteeVerdict::Deliver);
    assert!(!verdict.is_no_routee());
  }
}

#[test]
fn empty_groups_drop_the_message_without_dead_letters() {
  let verdict = SelectedRouteeVerdict::classify(SelectedRouteeShape::Several { len: 0 });
  assert_eq!(verdict, SelectedRouteeVerdict::DropEmptyGroup);
  assert!(!verdict.is_no_routee());
}

#[test]
fn non_empty_groups_receive_the_message_at_every_size_boundary() {
  for len in [1, 2, usize::MAX] {
    let verdict = SelectedRouteeVerdict::classify(SelectedRouteeShape::Several { len });
    assert_eq!(verdict, SelectedRouteeVerdict::Deliver);
    assert!(!verdict.is_no_routee());
  }
}
