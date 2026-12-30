// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for the choice of a [`PreparedBoundary`](super::PreparedBoundary).

use alloc::boxed::Box;
use alloc::string::{String, ToString};

use super::PreparedBoundary;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::runtime_setup::{BoundaryRuntimeSetup, RuntimeSource, DEFAULT_RUNTIMES};
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

fn default_runtime() -> Arc<dyn RuntimeSource> {
  Arc::from(Box::new(BoundaryRuntimeSetup::new(new_boundary())) as Box<dyn RuntimeSource>)
}

fn untouched_default() -> Arc<dyn RuntimeSource> {
  panic!("the choice of the caller leaves the defaults alone");
}

fn new_boundary() -> Arc<dyn ShardBoundary> {
  Arc::new(ChannelBoundary::new())
}

/// Returns the refusal of a system that `boundary`, `setup` and `defaults` are for.
fn refusal(
  boundary: Option<Arc<dyn ShardBoundary>>,
  setup: ActorSystemSetup,
  defaults: &[fn() -> Arc<dyn RuntimeSource>],
) -> Option<String> {
  PreparedBoundary::select_from(boundary, setup, defaults).err().map(|error| error.to_string())
}

#[test]
fn the_boundary_and_the_setup_of_the_caller_come_before_the_defaults() {
  let defaults: [fn() -> Arc<dyn RuntimeSource>; 2] = [untouched_default, untouched_default];
  for count in 0..=defaults.len() {
    let boundary = new_boundary();
    let passed = PreparedBoundary::select_from(Some(boundary.clone()), ActorSystemSetup::empty(), &defaults[..count]);
    assert!(passed.is_ok_and(|prepared| Arc::ptr_eq(prepared.boundary(), &boundary)));

    let setup = BoundaryRuntimeSetup::new(boundary.clone()).into();
    let brought = PreparedBoundary::select_from(None, setup, &defaults[..count]);
    assert!(brought.is_ok_and(|prepared| Arc::ptr_eq(prepared.boundary(), &boundary)));
  }
}

#[test]
fn a_boundary_next_to_a_setup_with_a_runtime_is_refused_and_stays_unused() {
  let setup = ActorSystemSetup::from(BoundaryRuntimeSetup::new(new_boundary()));
  let refused = refusal(Some(new_boundary()), setup.clone(), &[]).expect("two runtimes were chosen");
  assert!(refused.contains("leave one of them out"));

  assert_eq!(refusal(None, setup, &[]), None);
}

#[test]
fn only_one_default_runs_a_system_that_chose_nothing() {
  let none = refusal(None, ActorSystemSetup::empty(), &[]).expect("there is nothing to run on");
  assert!(none.contains("no default runtime is linked"));

  assert_eq!(refusal(None, ActorSystemSetup::empty(), &[default_runtime]), None);

  let two = refusal(None, ActorSystemSetup::empty(), &[untouched_default, untouched_default]);
  assert!(two.expect("there are two defaults").contains("2 default runtimes are linked"));
}

#[test]
fn the_kernel_links_no_default() {
  assert!(DEFAULT_RUNTIMES.is_empty());
}

#[test]
fn a_caller_drives_a_system_on_a_boundary() {
  let setup = BoundaryRuntimeSetup::new(Arc::new(ChannelBoundary::new()));
  let mut system = ActorSystem::create_with_setup("Driven", setup).expect("the system starts");
  system.run_until_idle();
  assert!(!system.run_one(), "the start leaves no message behind");
}
