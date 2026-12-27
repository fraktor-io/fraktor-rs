// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::ActorOwnershipVerdict::{self, AllowSameOwner, BindOwner, RejectForeignOwner};

const INCARNATIONS: [i32; 5] = [i32::MIN, -1, 0, 1, i32::MAX];

#[test]
fn the_first_delivery_binds_regardless_of_the_path_flag() {
  for incoming in INCARNATIONS {
    for same_path in [false, true] {
      assert_eq!(ActorOwnershipVerdict::decide(None, same_path, incoming), BindOwner);
    }
  }
}

#[test]
fn an_owner_can_access_its_state_again() {
  for owner in INCARNATIONS {
    assert_eq!(ActorOwnershipVerdict::decide(Some(owner), true, owner), AllowSameOwner);
  }
}

#[test]
fn equal_incarnations_do_not_authorize_a_different_path() {
  for owner in INCARNATIONS {
    assert_eq!(ActorOwnershipVerdict::decide(Some(owner), false, owner), RejectForeignOwner);
  }
}

#[test]
fn another_incarnation_cannot_take_over_the_same_path() {
  for (owner, incoming) in [(i32::MIN, i32::MAX), (i32::MAX, i32::MIN), (0, -1), (7, 8)] {
    assert_eq!(ActorOwnershipVerdict::decide(Some(owner), true, incoming), RejectForeignOwner);
  }
}

#[test]
fn a_different_path_and_incarnation_are_rejected() {
  assert_eq!(ActorOwnershipVerdict::decide(Some(-1), false, 1), RejectForeignOwner);
}
