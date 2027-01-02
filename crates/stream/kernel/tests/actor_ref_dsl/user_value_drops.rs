// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The builders hold several values of the user side by side, and the `Drop` of each panics (#4178).
//!
//! Pekko leaves such values to the garbage collector, which fails nobody. Two panics that meet end the process, so each
//! case runs in a child process. The refusal is `Source.scala:758-759`.

use std::{
  env,
  error::Error,
  fmt,
  hint::black_box,
  panic::{catch_unwind, AssertUnwindSafe},
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor_kernel::kernel::{
  actor::logging::{Debug, LogEvent, LogLevel},
  event::EventClass,
};
use fraktor_stream_kernel::kernel::traversal::Keep;

use super::{
  start, ActorProbe, ActorRef, CompletionMatcher, CompletionStrategy, FailureMatcher, Message, NotUsed,
  OverflowStrategy, Sink, Source, StageMessage, StageTarget, StreamError,
};

const IN_CHILD: &str = "FRAKTOR_ACTOR_REF_DSL_CHILD";
const NO_TARGET: &str = "the target has no reference (expected)";
const NO_COMPLETION: &str = "the value makes no message (expected)";
const NO_CLONE: &str = "the element has no clone (expected)";
const NO_MESSAGE: &str = "the failure has no message (expected)";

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

/// A value of the user, whose drop counts itself and panics. It is a capture, a message, an element and an error.
#[derive(Debug)]
struct Bomb(Arc<AtomicUsize>);

impl Bomb {
  /// Makes the closure that calls it own the bomb.
  const fn stay(&self) {
    black_box(self);
  }
}

impl Drop for Bomb {
  fn drop(&mut self) {
    panic!("the drop of value {} panics (expected)", self.0.fetch_add(1, Ordering::SeqCst));
  }
}

impl Clone for Bomb {
  fn clone(&self) -> Self {
    self.stay();
    panic!("{NO_CLONE}")
  }
}

impl fmt::Display for Bomb {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.stay();
    formatter.write_str("a failure of the user")
  }
}

impl Error for Bomb {}

/// Hands out bombs and counts their drops.
#[derive(Default)]
struct Bombs {
  armed: AtomicUsize,
  dropped: Arc<AtomicUsize>,
}

impl Bombs {
  fn arm(&self) -> Bomb {
    self.armed.fetch_add(1, Ordering::SeqCst);
    Bomb(Arc::clone(&self.dropped))
  }

  fn dropped(&self) -> usize {
    self.dropped.load(Ordering::SeqCst)
  }

  /// Each of the `expected` bombs has gone, and only once.
  fn assert_all_dropped(&self, expected: usize) {
    assert_eq!((self.armed.load(Ordering::SeqCst), self.dropped()), (expected, expected));
  }

  fn completion(&self) -> CompletionMatcher {
    let bomb = self.arm();
    CompletionMatcher::new(move |message| {
      bomb.stay();
      message.downcast_ref::<&str>().map(|_| CompletionStrategy::Draining)
    })
  }

  fn failure(&self) -> FailureMatcher {
    let bomb = self.arm();
    FailureMatcher::new(move |_message| {
      bomb.stay();
      None
    })
  }

  /// The function of a sink, which panics for the failure of the user.
  fn failure_message(&self) -> impl Fn(StreamError) -> Message + Send + Sync + 'static {
    let bomb = self.arm();
    move |error| {
      bomb.stay();
      assert!(error.downcast_ref::<Bomb>().is_none(), "{NO_MESSAGE}");
      Message::new("failed")
    }
  }

  fn target(&self) -> StageTarget {
    let bomb = self.arm();
    StageTarget::per_materialization(move |_cx| {
      bomb.stay();
      Err(StreamError::from_message("no such actor"))
    })
  }

  fn plain_source(&self, overflow: OverflowStrategy) -> Source<i32, ActorRef> {
    Source::actor_ref(self.completion(), self.failure(), 1, overflow)
  }

  /// A sink with a bomb in each of three functions and two messages.
  fn acknowledging_sink(&self, target: impl Into<StageTarget>) -> Sink<i32, NotUsed> {
    self.acknowledging_sink_until(target, Message::new(self.arm()))
  }

  /// A sink with a bomb in each of three functions and in the expected acknowledgement.
  fn acknowledging_sink_until(
    &self,
    target: impl Into<StageTarget>,
    on_complete_message: impl Into<StageMessage>,
  ) -> Sink<i32, NotUsed> {
    let (adapter, init) = (self.arm(), self.arm());
    Sink::actor_ref_with_ack(
      target,
      move |_acks, element: i32| {
        adapter.stay();
        Message::new(element)
      },
      move |_acks| {
        init.stay();
        Message::new("init")
      },
      Some(Expected(self.arm())),
      on_complete_message,
      self.failure_message(),
    )
  }

  /// A sink with a bomb in its two functions.
  fn delivering_sink(&self, target: impl Into<StageTarget>) -> Sink<i32, NotUsed> {
    let (tell, failure) = (self.arm(), self.arm());
    let tell = move |_element| tell.stay();
    let failure = move |_error| {
      failure.stay();
      0
    };
    Sink::actor_ref_with_delivery(target, tell, 0, failure)
  }
}

/// An acknowledgement that only the sink holds.
struct Expected(Bomb);

impl PartialEq for Expected {
  fn eq(&self, _other: &Self) -> bool {
    self.0.stay();
    false
  }
}

/// A target whose conversion panics.
struct NoTarget;

impl From<NoTarget> for StageTarget {
  fn from(_target: NoTarget) -> Self {
    panic!("{NO_TARGET}")
  }
}

/// A target that is still whole when another conversion panics.
struct ArmedTarget {
  _bomb: Bomb,
}

impl From<ArmedTarget> for StageTarget {
  fn from(_target: ArmedTarget) -> Self {
    panic!("the other conversion has panicked before")
  }
}

/// An acknowledgement or a completion message whose conversion panics.
struct NoCompletion;

impl From<NoCompletion> for StageMessage {
  fn from(_message: NoCompletion) -> Self {
    panic!("{NO_COMPLETION}")
  }
}

/// Returns the text of the panic of `body`.
fn panic_of<R>(body: impl FnOnce() -> R) -> String {
  let payload = catch_unwind(AssertUnwindSafe(body)).err().expect("a panic");
  StreamError::from_panic_payload(payload).to_string()
}

#[test]
fn a_refusal_of_a_source_reaches_the_caller() {
  in_a_child_process("a_refusal_of_a_source_reaches_the_caller", || {
    let bombs = Bombs::default();
    let refusal = panic_of(|| bombs.plain_source(OverflowStrategy::Backpressure));
    assert_eq!(refusal, "Backpressure overflowStrategy not supported");
    bombs.assert_all_dropped(2);
  });
}

#[test]
fn a_source_drops_its_values_one_by_one() {
  in_a_child_process("a_source_drops_its_values_one_by_one", || {
    let plain = Bombs::default();
    drop(plain.plain_source(OverflowStrategy::Fail));
    plain.assert_all_dropped(2);
    let acknowledged = Bombs::default();
    let source: Source<i32, ActorRef> = Source::actor_ref_with_ack(
      Some(acknowledged.target()),
      Message::new(acknowledged.arm()),
      acknowledged.completion(),
      acknowledged.failure(),
    );
    let copy = source.clone();
    drop(source);
    assert_eq!(acknowledged.dropped(), 0, "the copy has every value");
    drop(copy);
    acknowledged.assert_all_dropped(4);
  });
}

#[test]
fn a_sink_drops_its_values_one_by_one() {
  in_a_child_process("a_sink_drops_its_values_one_by_one", || {
    let (mut system, _supervisor, _materializer) = start("ActorRefDsl-drops");
    let target = ActorProbe::new(&mut system);
    let plain = Bombs::default();
    drop(Sink::<i32, _>::actor_ref(target.reference(), Message::new(plain.arm()), plain.failure_message()));
    plain.assert_all_dropped(2);
    let delivering = Bombs::default();
    drop(delivering.delivering_sink(delivering.target()));
    delivering.assert_all_dropped(3);
    let acknowledging = Bombs::default();
    drop(acknowledging.acknowledging_sink(acknowledging.target()));
    acknowledging.assert_all_dropped(6);
  });
}

/// The conversion of the target is code of the user, and it runs while the builder holds every value.
#[test]
fn a_panic_of_the_target_reaches_the_caller() {
  in_a_child_process("a_panic_of_the_target_reaches_the_caller", || {
    let delivering = Bombs::default();
    assert_eq!(panic_of(|| delivering.delivering_sink(NoTarget)), NO_TARGET);
    delivering.assert_all_dropped(2);
    let acknowledging = Bombs::default();
    assert_eq!(panic_of(|| acknowledging.acknowledging_sink(NoTarget)), NO_TARGET);
    acknowledging.assert_all_dropped(5);
  });
}

/// The conversion of the completion message is code of the user as well, and the target has not been converted yet
/// (#4224).
#[test]
fn a_panic_of_the_completion_message_reaches_the_caller() {
  in_a_child_process("a_panic_of_the_completion_message_reaches_the_caller", || {
    let bombs = Bombs::default();
    let target = ArmedTarget { _bomb: bombs.arm() };
    assert_eq!(panic_of(|| bombs.acknowledging_sink_until(target, NoCompletion)), NO_COMPLETION);
    bombs.assert_all_dropped(5);
  });
}

/// The same for the acknowledgement of a source (#4224).
#[test]
fn a_panic_of_the_acknowledgement_reaches_the_caller() {
  in_a_child_process("a_panic_of_the_acknowledgement_reaches_the_caller", || {
    let bombs = Bombs::default();
    let (target, completion, failure) = (bombs.target(), bombs.completion(), bombs.failure());
    let panic = panic_of(|| Source::<i32>::actor_ref_with_ack(Some(target), NoCompletion, completion, failure));
    assert_eq!(panic, NO_COMPLETION);
    bombs.assert_all_dropped(3);
  });
}

/// A source clones the element of a typed message, and the message drops the original.
#[test]
fn a_panicking_clone_of_an_element_fails_the_stream() {
  in_a_child_process("a_panicking_clone_of_an_element_fails_the_stream", || {
    let (mut system, _supervisor, materializer) = start("ActorRefDsl-clone");
    let mut out = ActorProbe::new(&mut system);
    let plain = Source::<Bomb>::actor_ref(super::completion(), super::failure(), 1, OverflowStrategy::Fail);
    let acknowledged =
      Source::<Bomb>::actor_ref_with_backpressure(Message::new("ack"), super::completion(), super::failure());
    for source in [plain, acknowledged] {
      let bombs = Bombs::default();
      let told = Sink::actor_ref(out.reference(), Message::new("done"), |error| Message::new(error.to_string()));
      let actor = source.to(told).run(&materializer).expect("the stream runs");
      actor.tell(bombs.arm(), actor.no_sender());
      out.expect_msg(NO_CLONE.to_owned());
      bombs.assert_all_dropped(1);
    }
  });
}

/// The failure function gets a copy of the error, whose last owner is the stage.
#[test]
fn a_panicking_failure_function_ends_the_stream() {
  in_a_child_process("a_panicking_failure_function_ends_the_stream", || {
    let (mut system, _supervisor, materializer) = start("ActorRefDsl-failure-function");
    let out = ActorProbe::new(&mut system);
    let plain = Bombs::default();
    let sink = Sink::actor_ref(out.reference(), Message::new("done"), plain.failure_message());
    let acknowledging = Bombs::default();
    for (bombs, sink, expected) in
      [(&plain, sink, 2), (&acknowledging, acknowledging.acknowledging_sink(out.reference()), 6)]
    {
      let error = Mutex::new(Some(StreamError::from_error(bombs.arm())));
      let failure = FailureMatcher::new(move |_message| error.lock().expect("the error").take());
      let source = Source::<i32>::actor_ref(CompletionMatcher::empty(), failure, 1, OverflowStrategy::Fail);
      let actor = source.to(sink).run(&materializer).expect("the stream runs");
      actor.tell("fail", actor.no_sender());
      system.run_until_idle();
      bombs.assert_all_dropped(expected);
    }
  });
}

/// An element whose copy panics in its `Drop`. The one in the message goes quietly.
#[derive(Debug)]
struct Copied {
  brittle: bool,
  drops: Arc<AtomicUsize>,
}

impl Clone for Copied {
  fn clone(&self) -> Self {
    Self { brittle: true, drops: Arc::clone(&self.drops) }
  }
}

impl Drop for Copied {
  fn drop(&mut self) {
    let drops = usize::from(self.brittle);
    self.drops.fetch_add(drops, Ordering::SeqCst);
    assert!(!self.brittle, "the drop of a copy panics (expected)");
  }
}

/// A subscriber of the event stream runs inside the call that logs the overflow (`ActorRefSource.scala:128-152`), while
/// the source holds the copy of the new element.
#[test]
fn a_panicking_log_subscriber_does_not_meet_the_drop_of_the_new_element() {
  in_a_child_process("a_panicking_log_subscriber_does_not_meet_the_drop_of_the_new_element", || {
    let (mut system, _supervisor, materializer) = start("ActorRefDsl-overflow-log");
    let subscriber = system.function_ref("panics-on-an-overflow", |_sender, message| {
      let log = message.downcast_ref::<Debug>().and_then(Debug::message);
      assert!(!log.is_some_and(|text| text.contains("buffer is full")), "the subscriber panics (expected)");
    });
    system.event_stream().set_log_level(LogLevel::Debug);
    system.event_stream().subscribe(Some(subscriber), EventClass::of::<Debug>());
    for overflow in [OverflowStrategy::DropHead, OverflowStrategy::DropTail, OverflowStrategy::DropBuffer] {
      let drops = Arc::new(AtomicUsize::new(0));
      let source = Source::<Copied>::actor_ref(super::completion(), super::failure(), 1, overflow);
      // Nobody subscribes, so there is no demand.
      let (actor, _publisher) =
        source.to_mat(Sink::as_publisher(false), Keep::both).run(&materializer).expect("the stream runs");
      for _ in 0..2 {
        actor.tell(Copied { brittle: false, drops: Arc::clone(&drops) }, actor.no_sender());
      }
      system.run_until_idle();
      assert!(system.is_actor_terminated(&actor), "{overflow:?}: the panic fails the stage");
      assert_eq!(drops.load(Ordering::SeqCst), 2, "{overflow:?}: the buffered copy and the new one have gone");
    }
  });
}
