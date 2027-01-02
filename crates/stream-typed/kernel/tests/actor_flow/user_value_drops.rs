// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A reply, its context and its error are values of the user, and the `Drop` of each panics (#4178).
//!
//! A flow clones a reply that its sender keeps. When that `Clone` panics, the flow still owns the reply and the
//! context. Pekko leaves them to the garbage collector, which fails nobody. Two panics that meet end the process, so
//! each case runs in a child process.

use std::{
  env,
  error::Error,
  fmt::{self, Debug},
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::operators::MapStage;

use super::{collect, timeout, ActorFlow, ActorRef, ActorTestKit, Behaviors, GraphFlow, Message, NotUsed, StatusReply};

const IN_CHILD: &str = "FRAKTOR_ACTOR_FLOW_CHILD";
const NO_CLONE: &str = "the reply has no clone (expected)";
const NO_ANSWER: &str = "no answer (expected)";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let name = format!("{}::{name}", module_path!().split_once("::").expect("a module of this test").1);
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// A value of the user, whose drop counts itself and panics. It is a context and an error.
#[derive(Debug)]
struct Bomb(Arc<AtomicUsize>);

impl Drop for Bomb {
  fn drop(&mut self) {
    panic!("the drop of value {} panics (expected)", self.0.fetch_add(1, Ordering::SeqCst));
  }
}

impl fmt::Display for Bomb {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{NO_ANSWER}, {} drops", self.0.load(Ordering::SeqCst))
  }
}

impl Error for Bomb {}

type Kept = Arc<Mutex<Option<Message>>>;

/// A reply whose `Clone` panics. Its sender lets go of the copy that it keeps just then, so that the flow is the last
/// owner.
#[derive(Debug)]
struct Reply {
  _bomb: Bomb,
  kept: Kept,
}

impl Clone for Reply {
  fn clone(&self) -> Self {
    drop(self.kept.lock().expect("the kept copy").take());
    panic!("{NO_CLONE}")
  }
}

/// Asks one question through the flow of `build`, which an actor answers with the message of `answer` while it keeps
/// a copy. Returns the failure of the stream.
fn failure_of<A: Send + Sync + 'static, O: Send + 'static>(
  answer: impl Fn(Reply) -> Message + Send + Sync + 'static,
  drops: &Arc<AtomicUsize>,
  build: impl FnOnce(&ActorRef<ActorRef<A>>) -> GraphFlow<i32, O, NotUsed>,
) -> String {
  let mut kit = ActorTestKit::new("ActorFlowDrops");
  let counter = Arc::clone(drops);
  let replier = kit.spawn(Behaviors::receive_message(move |to: ActorRef<A>| {
    let kept = Kept::default();
    let reply = answer(Reply { _bomb: Bomb(Arc::clone(&counter)), kept: Arc::clone(&kept) });
    *kept.lock().expect("the kept copy") = Some(reply.clone());
    let to = to.classic_ref().expect("a classic reference");
    to.tell(reply, to.no_sender());
    Behaviors::same()
  }));
  let silent = build(&replier).via(GraphFlow::from_flow_stage(MapStage::new(|_: O| ())));
  let failure = collect(&kit, vec![1], silent, || {}).expect_err("the stream fails");
  kit.shutdown_test_kit();
  failure
}

/// Gives each input a context whose drop panics.
fn with_bomb(drops: &Arc<AtomicUsize>) -> GraphFlow<i32, (i32, Bomb), NotUsed> {
  let drops = Arc::clone(drops);
  GraphFlow::from_flow_stage(MapStage::new(move |input| (input, Bomb(Arc::clone(&drops)))))
}

#[test]
fn a_reply_without_a_clone_fails_the_stream() {
  in_a_child_process("a_reply_without_a_clone_fails_the_stream", || {
    let drops = Arc::default();
    let failure = failure_of(Message::new, &drops, |target| {
      ActorFlow::ask(1, target, timeout(), |_, to: ActorRef<Reply>| to).expect("a flow")
    });
    assert_eq!((failure.as_str(), drops.load(Ordering::SeqCst)), (NO_CLONE, 1));
  });
}

#[test]
fn a_reply_without_a_clone_lets_its_context_go() {
  in_a_child_process("a_reply_without_a_clone_lets_its_context_go", || {
    let drops = Arc::default();
    let failure = failure_of(Message::new, &drops, |target| {
      let ask = ActorFlow::ask_with_context(1, target, timeout(), |_, to: ActorRef<Reply>| to).expect("a flow");
      with_bomb(&drops).via(ask)
    });
    assert_eq!((failure.as_str(), drops.load(Ordering::SeqCst)), (NO_CLONE, 2));
  });
}

#[test]
fn a_status_reply_without_a_clone_fails_the_stream() {
  in_a_child_process("a_status_reply_without_a_clone_fails_the_stream", || {
    let drops = Arc::default();
    let answer = |reply| Message::new(StatusReply::success(reply));
    let failure = failure_of(answer, &drops, |target| {
      ActorFlow::ask_with_status(1, target, timeout(), |_, to: ActorRef<StatusReply<Reply>>| to).expect("a flow")
    });
    assert_eq!((failure.as_str(), drops.load(Ordering::SeqCst)), (NO_CLONE, 1));
  });
}

/// The context of a failed reply goes while the flow holds the error.
#[test]
fn a_failed_status_reply_lets_its_context_go() {
  in_a_child_process("a_failed_status_reply_lets_its_context_go", || {
    let drops: Arc<AtomicUsize> = Arc::default();
    let mut kit = ActorTestKit::new("ActorFlowFailedDrops");
    let counter = Arc::clone(&drops);
    let replier = kit.spawn(Behaviors::receive_message(move |to: ActorRef<StatusReply<String>>| {
      to.tell(StatusReply::error(Bomb(Arc::clone(&counter))));
      Behaviors::same()
    }));
    let ask = ActorFlow::ask_with_status_and_context(1, &replier, timeout(), |_, to| to).expect("a flow");
    let flow = with_bomb(&drops).via(ask).via(GraphFlow::from_flow_stage(MapStage::new(|_: (String, Bomb)| ())));
    let failure = collect(&kit, vec![1], flow, || {}).expect_err("the stream fails");
    assert!(failure.starts_with(NO_ANSWER), "{failure}");
    assert_eq!(drops.load(Ordering::SeqCst), 2);
    kit.shutdown_test_kit();
  });
}
