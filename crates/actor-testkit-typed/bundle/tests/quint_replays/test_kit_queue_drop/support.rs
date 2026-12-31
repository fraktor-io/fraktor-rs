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
  any::Any,
  panic::{self, AssertUnwindSafe},
  sync::mpsc,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    fsm::{Fsm, FsmState, FsmView},
    ActorContext as ClassicActorContext,
  },
  message::Message,
};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors};
use fraktor_testkit_typed::behavior_test_kit::BehaviorTestKit;

use super::value::{Notes, Value};

/// Runs a test of the user that fails, and returns the message it fails with.
pub(super) fn failure_of(test: impl FnOnce()) -> String {
  text_of(panic::catch_unwind(AssertUnwindSafe(test)).expect_err("the test fails"))
}

/// The message of a panic.
pub(super) fn text_of(panic: Box<dyn Any + Send>) -> String {
  match panic.downcast::<String>() {
    | Ok(text) => *text,
    | Err(panic) => (*panic.downcast::<&str>().expect("the message of a panic is a text")).to_owned(),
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

/// A machine with one state, whose data is a value of the user.
pub(super) fn machine(context: &mut ClassicActorContext<'_>) -> Fsm<u32, Option<Value>> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, None);
  fsm.when(1, |_context: &mut ClassicActorContext<'_>, _view: &FsmView<u32>, _event: &Message, _data| {
    Ok(Some(FsmState::stay()))
  });
  fsm
}
