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

//! The owners of values of the user, each driven through its own calls.

mod classic_kit;
mod inbox;
mod logging;
mod machine;
mod probe;
mod reply;
mod scheduler;

use std::{thread, time::Duration};

use fraktor_testkit::test_kit_extension::TestTimeFactor;

use self::{
  classic_kit::ClassicKit, inbox::Inbox, logging::Logging, machine::Machine, probe::Probe, reply::Reply,
  scheduler::Scheduler,
};
use super::{
  stage::{Call, Kind, Slot, Values},
  value::Value,
};

/// The limit of a block that takes longer.
const LIMIT: Duration = Duration::from_millis(1);

/// What the walks ask an owner for. The model asks each one only for what it offers.
pub(super) trait Owner {
  /// A message or a reply arrives, or a callback is scheduled.
  fn arrive(&mut self, _value: Value) {
    panic!("nothing arrives here");
  }

  /// Receives the `count` values that wait.
  fn receive(&mut self, _count: usize) -> Vec<Value> {
    panic!("the test receives nothing from here");
  }

  /// Receives one value and lets the share of the test go.
  fn glance(&mut self) {
    panic!("the last message is not kept here");
  }

  fn install(&mut self, slot: Slot, _value: Value) {
    panic!("no {slot:?} is kept here");
  }

  /// `value` arrives, and the auto-pilot has no more to do.
  fn end_pilot(&mut self, _value: Value) {
    panic!("no auto-pilot is kept here");
  }

  /// Lets every callback come due.
  fn run_due(&mut self) {
    panic!("no callback waits here");
  }

  /// Cancels the callback that was scheduled last.
  fn cancel(&mut self) {
    panic!("no callback waits here");
  }

  /// Makes `call` fail while `waiting` values wait, and tells whether the test shows the message of the call.
  fn fail(&mut self, call: Call, waiting: usize, values: &mut Values) -> bool;

  fn close_before_its_system(self: Box<Self>);

  fn close_after_its_system(self: Box<Self>) {
    panic!("this owner has no system that could end first");
  }

  fn close_after_its_actor(self: Box<Self>) {
    panic!("the test cannot stop an actor here");
  }
}

pub(super) fn open(kind: Kind) -> Box<dyn Owner> {
  match kind {
    | Kind::Probe => Box::new(Probe::open()),
    | Kind::Inbox => Box::new(Inbox::open()),
    | Kind::Kit => Box::new(ClassicKit::open()),
    | Kind::Scheduler => Box::new(Scheduler::open()),
    | Kind::Reply => Box::new(Reply::open()),
    | Kind::Logging => Box::new(Logging::open()),
    | Kind::Machine => Box::new(Machine::open()),
  }
}

/// A time that no block of these tests takes.
fn too_long() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(9))
}

/// Takes longer than [`LIMIT`].
fn exceed_the_limit() {
  thread::sleep(TestTimeFactor::from_env().dilated(LIMIT * 2));
}

fn is_too_quick(failure: &str) -> bool {
  failure.starts_with("block took") && failure.contains("should at least have been")
}

fn is_too_slow(failure: &str) -> bool {
  failure.starts_with("block took") && failure.contains("exceeding")
}

/// Ends a walk that the model and the driver do not read alike.
fn unknown(call: Call) -> bool {
  panic!("the model does not ask this owner for {call:?}")
}
