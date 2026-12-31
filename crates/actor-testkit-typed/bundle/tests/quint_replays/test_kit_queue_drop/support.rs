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

//! What the child processes and the replay share.

use std::{
  panic::{self, AssertUnwindSafe},
  sync::mpsc,
};

use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors};
use fraktor_testkit_typed::behavior_test_kit::BehaviorTestKit;

use super::value::{Notes, Value};

/// Runs a test of the user that fails, and returns the message it fails with.
pub(super) fn failure_of(test: impl FnOnce()) -> String {
  let failure = panic::catch_unwind(AssertUnwindSafe(test)).expect_err("the test fails");
  match failure.downcast::<String>() {
    | Ok(text) => *text,
    | Err(failure) => (*failure.downcast::<&str>().expect("the message of a panic is a text")).to_owned(),
  }
}

/// A kit whose inbox `receive_all` refuses once the adapter has got a message.
pub(super) fn kit_with_an_adapter(notes: &Notes) -> (BehaviorTestKit<Value>, ActorRef<u32>) {
  let (sender, adapters) = mpsc::channel::<ActorRef<u32>>();
  let unused = notes.clone();
  let kit = BehaviorTestKit::new(Behaviors::setup(move |context| {
    let unused = unused.clone();
    sender.send(context.message_adapter(move |_: u32| unused.value(9))).expect("the test waits for the adapter");
    Behaviors::empty()
  }));
  let adapter = adapters.recv().expect("the behavior has started");
  (kit, adapter)
}
