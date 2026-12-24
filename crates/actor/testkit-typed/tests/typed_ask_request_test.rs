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

//! What the function that makes the request of a typed ask does to the ask
//! (#2489).
//!
//! `AskPattern.askClassic` makes the promise, whose timeout starts there, then
//! the request, names the class of the request in the promise, and sends the
//! request (`AskPattern.scala:144-183`). `ActorContextImpl.ask` pipes the future
//! that this returns (`ActorContextImpl.scala:230-234`). So a function that
//! panics leaves nobody who waits for the outcome, and the reply reference ends
//! by its timeout (`AskSupport.scala:728-745`).

use std::{
  panic::{self, panic_any, AssertUnwindSafe},
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{pattern::AskError, routing::TimeoutException};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behaviors, SupervisorStrategy},
  context::ActorContext,
  pattern::AskPattern,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, TestException};

/// The timeout of an ask that nobody answers in time.
const SHORT: Duration = Duration::from_millis(100);
/// The timeout of an ask that ends by its reply.
const LONG: Duration = Duration::from_secs(60);

#[derive(Clone, Debug)]
struct Question {
  reply_to: ActorRef<String>,
}

/// The reply reference that the function which makes the request got.
#[derive(Clone, Default)]
struct Kept(Arc<Mutex<Option<ActorRef<String>>>>);

impl Kept {
  fn keep(&self, reply_to: &ActorRef<String>) {
    *self.0.lock().unwrap() = Some(reply_to.clone());
  }

  fn reply_to(&self) -> ActorRef<String> {
    self.0.lock().unwrap().clone().expect("the function that makes the request ran")
  }
}

fn outcome(result: Result<String, TimeoutException>) -> String {
  match result {
    | Ok(reply) => format!("reply: {reply}"),
    | Err(error) => error.message().to_owned(),
  }
}

/// Spawns an actor that asks `target` once with what `create_request` makes. It
/// says "asked" or "panicked" and then tells each outcome it gets.
fn ask(
  kit: &ActorTestKit,
  target: &ActorRef<Question>,
  timeout: Duration,
  create_request: impl Fn(ActorRef<String>) -> Question + Clone + Send + Sync + 'static,
) -> TestProbe<String> {
  let seen = kit.create_test_probe::<String>();
  let (target, report) = (target.clone(), seen.actor_ref().clone());
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    let create_request = create_request.clone();
    let asked = panic::catch_unwind(AssertUnwindSafe(|| ctx.ask(&target, timeout, create_request, outcome)));
    report.tell(if asked.is_ok() { "asked" } else { "panicked" }.to_owned());
    let report = report.clone();
    Behaviors::receive_message(move |outcome| {
      report.tell(outcome);
      Behaviors::same()
    })
  }));
  seen
}

/// Checks that the reference in `kept` ends by the `timeout` of the ask that
/// began at `began`, and neither before nor by anything else.
fn assert_ends_by_its_timeout(kit: &ActorTestKit, kept: &Kept, began: Instant, timeout: Duration) {
  kit.create_test_probe::<()>().expect_terminated(&kept.reply_to());
  assert!(began.elapsed() >= timeout, "the reply reference ended {:?} after the ask", began.elapsed());
}

#[test]
fn a_panic_of_the_request_function_leaves_the_asker_no_outcome() {
  let kit = ActorTestKit::new("AskRequestPanics");
  let asked = kit.create_test_probe::<Question>();
  let timeout = kit.test_kit_settings().dilated(SHORT);
  let kept = Kept::default();
  let keeps = kept.clone();
  let began = Instant::now();

  let seen = ask(&kit, asked.actor_ref(), timeout, move |reply_to| {
    keeps.keep(&reply_to);
    panic_any(TestException::new("cannot make the request"))
  });

  seen.expect_message("panicked".to_owned());
  assert_ends_by_its_timeout(&kit, &kept, began, timeout);
  seen.expect_no_message();
  asked.expect_no_message();
}

#[test]
fn an_asker_restarted_by_its_request_function_gets_no_outcome() {
  let kit = ActorTestKit::new("AskRequestRestarts");
  let target = kit.spawn(Behaviors::ignore::<Question>());
  let seen = kit.create_test_probe::<String>();
  let timeout = kit.test_kit_settings().dilated(SHORT);
  let kept = Kept::default();
  let (keeps, report) = (kept.clone(), seen.actor_ref().clone());
  let behavior = Behaviors::setup(move |_: &mut dyn ActorContext<String>| {
    report.tell("started".to_owned());
    let (target, keeps, report) = (target.clone(), keeps.clone(), report.clone());
    Behaviors::receive(move |ctx: &mut dyn ActorContext<String>, message: String| {
      if message == "ask" {
        let keeps = keeps.clone();
        let panics = move |reply_to: ActorRef<String>| -> Question {
          keeps.keep(&reply_to);
          panic_any(TestException::new("cannot make the request"))
        };
        ctx.ask(&target, timeout, panics, outcome);
      } else {
        report.tell(message);
      }
      Behaviors::same()
    })
  });
  let asker = kit.spawn(Behaviors::supervise(behavior).on_failure::<TestException>(SupervisorStrategy::restart()));
  seen.expect_message("started".to_owned());
  let began = Instant::now();

  asker.tell("ask".to_owned());

  seen.expect_message("started".to_owned());
  assert_ends_by_its_timeout(&kit, &kept, began, timeout);
  seen.expect_no_message();
}

// The promise takes the first message to its reference, whoever sends it and
// whether or not the request has left (`AskSupport.scala:615-630`).
#[test]
fn a_reply_from_the_request_function_is_the_outcome_and_the_request_still_leaves() {
  let kit = ActorTestKit::new("AskRequestReplies");
  let asked = kit.create_test_probe::<Question>();
  let dead_letters = kit.create_dead_letter_probe();

  let seen = ask(&kit, asked.actor_ref(), LONG, |reply_to| {
    reply_to.tell("from the request".to_owned());
    Question { reply_to }
  });

  seen.expect_message("asked".to_owned());
  seen.expect_message("reply: from the request".to_owned());
  asked.receive_message().reply_to.tell("too late".to_owned());
  let letter = dead_letters.receive_message();
  assert_eq!(letter.with_message(String::clone).as_deref(), Some("too late"));
  seen.expect_no_message();
}

#[test]
fn a_reply_before_the_request_function_panics_reaches_nobody() {
  let kit = ActorTestKit::new("AskRequestRepliesAndPanics");
  let asked = kit.create_test_probe::<Question>();
  let dead_letters = kit.create_dead_letter_probe();
  let kept = Kept::default();
  let keeps = kept.clone();

  let seen = ask(&kit, asked.actor_ref(), LONG, move |reply_to| {
    keeps.keep(&reply_to);
    reply_to.tell("from the request".to_owned());
    panic_any(TestException::new("cannot make the request"))
  });

  seen.expect_message("panicked".to_owned());
  kit.create_test_probe::<()>().expect_terminated(&kept.reply_to());
  seen.expect_no_message();
  asked.expect_no_message();
  dead_letters.expect_no_message();
}

/// Checks the failure of an ask of a [`Question`] whose timeout passed before
/// the request was made: it cannot name the class of the request yet
/// (`AskPattern.scala:160-161, 181`).
fn assert_names_no_request(failure: &str) {
  assert!(failure.starts_with("Ask timed out on ["), "{failure}");
  assert!(failure.contains("Message of type [unknown]."), "{failure}");
}

#[test]
fn a_context_ask_that_times_out_before_its_request_is_made_names_no_request() {
  let kit = ActorTestKit::new("AskRequestIsSlow");
  let asked = kit.create_test_probe::<Question>();
  let dead_letters = kit.create_dead_letter_probe();
  let timeout = kit.test_kit_settings().dilated(SHORT);
  let kept = Kept::default();
  let (keeps, waits) = (kept.clone(), timeout * 2);

  let seen = ask(&kit, asked.actor_ref(), timeout, move |reply_to| {
    keeps.keep(&reply_to);
    thread::sleep(waits);
    Question { reply_to }
  });

  seen.expect_message("asked".to_owned());
  assert_names_no_request(&seen.receive_message());
  asked.receive_message().reply_to.tell("too late".to_owned());
  let letter = dead_letters.receive_message();
  assert_eq!(letter.with_message(String::clone).as_deref(), Some("too late"));
  assert_eq!(&letter.recipient().path(), kept.reply_to().path());
  seen.expect_no_message();
}

#[test]
fn a_typed_ask_names_its_request_once_it_is_made() {
  let kit = ActorTestKit::new("AskPatternNames");
  let target = kit.spawn(Behaviors::ignore::<Question>());
  let scheduler = kit.system().scheduler();
  let settings = kit.test_kit_settings();
  let (timeout, patience) = (settings.dilated(SHORT), settings.dilated(LONG));
  let failure = |waits: Duration| {
    let question = move |reply_to| {
      thread::sleep(waits);
      Question { reply_to }
    };
    match AskPattern::ask(&target, timeout, scheduler.as_ref(), question).try_await_result(patience) {
      | Err(AskError::AskTimedOut(error)) => error.message().to_owned(),
      | other => panic!("the ask ended with {other:?}"),
    }
  };

  assert_names_no_request(&failure(timeout * 2));
  let named = failure(Duration::ZERO);
  assert!(named.contains("::Question]."), "{named}");
}

#[test]
fn a_panic_of_the_request_function_leaves_the_reply_reference_of_a_typed_ask_to_its_timeout() {
  let kit = ActorTestKit::new("AskPatternPanics");
  let asked = kit.create_test_probe::<Question>();
  let scheduler = kit.system().scheduler();
  let timeout = kit.test_kit_settings().dilated(SHORT);
  let kept = Kept::default();
  let began = Instant::now();

  let ask = panic::catch_unwind(AssertUnwindSafe(|| {
    AskPattern::ask(asked.actor_ref(), timeout, scheduler.as_ref(), |reply_to: ActorRef<String>| -> Question {
      kept.keep(&reply_to);
      panic_any(TestException::new("cannot make the request"))
    })
  }));

  assert!(ask.is_err(), "the panic reaches the caller");
  assert_ends_by_its_timeout(&kit, &kept, began, timeout);
  asked.expect_no_message();
}
