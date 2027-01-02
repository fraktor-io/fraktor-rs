// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A reply of the user whose `Clone` and whose `Drop` panic (#4178).
//!
//! The stage clones a reply that its sender keeps, and owns the message meanwhile. Two panics that meet end the
//! process, so the case runs in a child process.

use std::{
  env,
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use super::{
  default_timeout, Actor, ActorContext, ActorError, ActorStreamProbe, AskStage, Attributes, Message, Props, TestSystem,
};

const IN_CHILD: &str = "FRAKTOR_FLOW_ASK_CHILD";
const TEST: &str = "flow_ask::user_value_drops::a_reply_without_a_clone_fails_the_stream";
const NO_CLONE: &str = "the reply has no clone (expected)";

/// Its sender lets go of the copy that it keeps when the stage clones it, so that the stage is the last owner.
#[derive(Debug)]
struct Brittle {
  kept: Arc<Mutex<Option<Message>>>,
  drops: Arc<AtomicUsize>,
}

impl PartialEq for Brittle {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.kept, &other.kept)
  }
}

impl Clone for Brittle {
  fn clone(&self) -> Self {
    drop(self.kept.lock().expect("the kept copy").take());
    panic!("{NO_CLONE}")
  }
}

impl Drop for Brittle {
  fn drop(&mut self) {
    panic!("the drop of reply {} panics (expected)", self.drops.fetch_add(1, Ordering::SeqCst));
  }
}

/// Answers each question with a message that it keeps a copy of.
struct Keeper(Arc<AtomicUsize>);

impl Actor for Keeper {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let kept = Arc::new(Mutex::new(None));
    let reply = Message::new(Brittle { kept: Arc::clone(&kept), drops: Arc::clone(&self.0) });
    *kept.lock().expect("the kept copy") = Some(reply.clone());
    context.sender().tell(reply, context.self_ref());
    Ok(())
  }
}

#[test]
fn a_reply_without_a_clone_fails_the_stream() {
  if env::var_os(IN_CHILD).is_none() {
    let output = Command::new(env::current_exe().expect("the path of this test binary"))
      .args(["--exact", TEST, "--nocapture"])
      .env(IN_CHILD, "1")
      .output()
      .expect("the test binary runs again");
    let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    assert!(output.status.success(), "the child ended with {}:\n{stdout}\n{stderr}", output.status);
    assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
    return;
  }
  let (mut system, supervisor) = TestSystem::start("FlowAskSpec-drops");
  let drops = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&drops);
  let keeper = system.actor_of_named(Props::new(move || Keeper(Arc::clone(&counter))), "keeper").expect("keeper");
  let mut probe = ActorStreamProbe::<i32, Brittle>::flow(
    &supervisor,
    Box::new(AskStage::<i32, Brittle>::simple(keeper, default_timeout())),
    &Attributes::none(),
  );
  probe.request(1);
  probe.expect_request().send_next(1);
  assert_eq!(probe.expect_error().to_string(), NO_CLONE);
  assert_eq!(drops.load(Ordering::SeqCst), 1);
}
