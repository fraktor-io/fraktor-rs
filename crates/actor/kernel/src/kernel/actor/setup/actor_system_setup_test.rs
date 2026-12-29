// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for [`ActorSystemSetup`](super::ActorSystemSetup).

use alloc::sync::Arc;

use super::super::{ActorSystemSetup, Setup};
use crate::kernel::actor::error::ConfigurationError;
use crate::kernel::runtime_setup::{PreparedBoundary, RuntimeSource};

#[derive(Clone, Debug, PartialEq)]
struct First(u32);

#[derive(Clone, Debug, PartialEq)]
struct Second(u32);

impl Setup for First {}
impl Setup for Second {}

/// A setup with a runtime of its own type for each `N`.
#[derive(Debug, PartialEq)]
struct Runtime<const N: u32>;

impl<const N: u32> RuntimeSource for Runtime<N> {
  fn prepare(&self, _setup: ActorSystemSetup) -> Result<PreparedBoundary, ConfigurationError> {
    panic!("no test starts a system on runtime {N}");
  }
}

impl<const N: u32> Setup for Runtime<N> {
  fn runtime_source(&self) -> Option<&dyn RuntimeSource> {
    Some(self)
  }
}

#[test]
fn an_empty_setup_holds_nothing() {
  let setups = ActorSystemSetup::empty();
  assert_eq!(setups.get::<First>(), None);
  assert_eq!(ActorSystemSetup::default().get::<Second>(), None);
}

#[test]
fn the_later_of_two_setups_of_one_type_wins_when_created_from_a_set() {
  let setups =
    ActorSystemSetup::from_setups([Arc::new(First(1)) as Arc<dyn Setup>, Arc::new(Second(2)), Arc::new(First(3))]);
  assert_eq!(setups.get::<First>(), Some(&First(3)));
  assert_eq!(setups.get::<Second>(), Some(&Second(2)));
}

#[test]
fn adding_a_setup_leaves_a_clone_taken_before_unchanged() {
  let before = ActorSystemSetup::empty().with_setup(First(1));
  let after = before.clone().with_setup(First(2)).and(Second(3));
  assert_eq!(before.get::<First>(), Some(&First(1)));
  assert_eq!(before.get::<Second>(), None);
  assert_eq!(after.get::<First>(), Some(&First(2)));
  assert_eq!(after.get::<Second>(), Some(&Second(3)));
}

#[test]
fn a_setup_of_one_type_is_not_returned_for_another() {
  let setups = First(1).and(First(2));
  assert_eq!(setups.get::<First>(), Some(&First(2)));
  assert_eq!(setups.get::<Second>(), None);
}

#[test]
fn get_returns_the_registered_instance() {
  let registered = Arc::new(First(1));
  let setups = ActorSystemSetup::from_setups([Arc::clone(&registered) as Arc<dyn Setup>]).and(Second(2));
  let cloned = setups.clone();

  assert!(setups.get::<First>().is_some_and(|setup| core::ptr::eq(setup, Arc::as_ptr(&registered))));
  assert!(cloned.get::<First>().is_some_and(|setup| core::ptr::eq(setup, Arc::as_ptr(&registered))));
}

#[test]
fn a_set_keeps_the_runtime_that_was_added_last_and_every_other_setup() {
  let added = Runtime::<1>.and(First(1)).with_setup(Runtime::<2>);
  let given = ActorSystemSetup::from_setups([
    Arc::new(Runtime::<1>) as Arc<dyn Setup>,
    Arc::new(First(1)),
    Arc::new(Runtime::<2>),
  ]);
  for setups in [added, given] {
    assert_eq!(setups.get::<Runtime<1>>(), None);
    assert_eq!(setups.get::<Runtime<2>>(), Some(&Runtime::<2>));
    assert_eq!(setups.get::<First>(), Some(&First(1)));
    assert!(setups.runtime_source().is_some());
  }
}

#[test]
fn a_setup_without_a_runtime_leaves_the_runtime_in_the_set() {
  let setups = ActorSystemSetup::from(Runtime::<1>).with_setup(First(1)).with_setup(First(2));
  assert_eq!(setups.get::<Runtime<1>>(), Some(&Runtime::<1>));
  assert!(ActorSystemSetup::from(First(1)).runtime_source().is_none());
}
