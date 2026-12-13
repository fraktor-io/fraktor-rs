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

use super::SingleChild;
use crate::kernel::actor::actor_ref::{ActorUid, ParentCell, UidSelector};

const SEVEN: Option<ActorUid> = Some(ActorUid::new(7));
const NINE: Option<ActorUid> = Some(ActorUid::new(9));

fn pick(cell: Option<ActorUid>, function_ref: Option<ActorUid>, requested: UidSelector) -> SingleChild {
  SingleChild::pick_from(ParentCell::Current, cell, function_ref, requested)
}

#[test]
fn any_reaches_the_cell_child_of_any_incarnation() {
  assert!(matches!(pick(SEVEN, None, UidSelector::ANY), SingleChild::Cell));
}

#[test]
fn hash_zero_reaches_what_any_reaches() {
  assert!(matches!(pick(SEVEN, None, UidSelector::from_raw(0)), SingleChild::Cell));
  assert!(matches!(pick(None, NINE, UidSelector::from_raw(0)), SingleChild::FunctionRef));
}

#[test]
fn the_uid_of_the_cell_child_reaches_it() {
  assert!(matches!(pick(SEVEN, NINE, UidSelector::from_raw(7)), SingleChild::Cell));
}

#[test]
fn another_uid_falls_back_to_the_function_ref_of_that_uid() {
  assert!(matches!(pick(SEVEN, NINE, UidSelector::from_raw(9)), SingleChild::FunctionRef));
}

#[test]
fn another_uid_reaches_nobody() {
  assert!(matches!(pick(SEVEN, NINE, UidSelector::from_raw(8)), SingleChild::Nobody));
  assert!(matches!(pick(SEVEN, None, UidSelector::from_raw(8)), SingleChild::Nobody));
}

#[test]
fn no_child_reaches_nobody() {
  assert!(matches!(pick(None, None, UidSelector::ANY), SingleChild::Nobody));
}

#[test]
fn a_terminated_parent_reaches_nobody() {
  let picked = SingleChild::pick_from(ParentCell::Terminated, SEVEN, NINE, UidSelector::ANY);
  assert!(matches!(picked, SingleChild::Nobody));
}

#[test]
fn only_the_current_parent_sees_children() {
  assert!(ParentCell::from_current(true).sees_children());
  assert!(!ParentCell::from_current(false).sees_children());
}
