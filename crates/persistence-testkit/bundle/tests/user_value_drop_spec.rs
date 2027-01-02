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

//! The drops of what the test kits hold for the user, if each value panics (#3974).
//!
//! A second panic while the first one unwinds aborts the process. So every case runs in a child
//! process of this binary. Pekko leaves the results and the policies to the garbage collector
//! (`DurableStateBehaviorTestKit.scala:118-160`, `ProcessingPolicy.scala:93-135`).

use std::{
  cell::Cell,
  env,
  panic::{catch_unwind, AssertUnwindSafe},
  process::Command as Process,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_persistence_testkit::{
  dilated,
  kit::{
    DurableStateTestKitPlugin, JournalOperation, PersistenceTestKit, PersistenceTestKitPlugin, ProcessingPolicy,
    ProcessingResult, TestKitError,
  },
  memory::InMemoryDurableStateStore,
  state_kit::{DurableStateBehaviorTestKit, SerializationSettings},
};
use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit_typed::actor_test_kit::{ActorTestKit, TestKitCommand};

const IN_CHILD: &str = "FRAKTOR_USER_VALUE_DROP_CHILD";

thread_local! {
  /// Whether the drop of a value panics on this thread. The actors have copies on other threads.
  static ARMED: Cell<bool> = const { Cell::new(false) };
}

static DROPPED: AtomicUsize = AtomicUsize::new(0);

#[derive(Clone, Debug, PartialEq)]
struct Held(&'static str);

impl Drop for Held {
  fn drop(&mut self) {
    if ARMED.get() {
      DROPPED.fetch_add(1, Ordering::Relaxed);
      panic!("the drop of the {} panics (expected)", self.0);
    }
  }
}

/// Runs `body` in a child process.
fn alone(name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Process::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// Runs `body`, in which the drop of each of `count` values panics.
fn drops_each(count: usize, body: impl FnOnce()) {
  ARMED.set(true);
  body();
  ARMED.set(false);
  assert_eq!(DROPPED.load(Ordering::Relaxed), count, "each value goes once");
}

#[derive(Clone, Debug, PartialEq)]
struct Command {
  held: Held,
  reply_to: Option<ActorRef<Held>>,
}

impl Command {
  const fn new(reply_to: Option<ActorRef<Held>>) -> Self {
    Self { held: Held("command"), reply_to }
  }
}

fn on_command(_: &Held, command: &Command) -> Effect<Held> {
  match &command.reply_to {
    | Some(reply_to) => Effect::reply(reply_to.clone(), Held("reply")).into(),
    | None => Effect::none().into(),
  }
}

/// Lets `body` run commands against an aggregate that keeps its state and replies if it is asked to.
fn with_aggregate(
  body: impl FnOnce(&ActorTestKit<TestKitCommand>, DurableStateBehaviorTestKit<'_, Command, Held, TestKitCommand>),
) {
  let store = Arc::new(InMemoryDurableStateStore::new());
  let setup = ActorSystemSetup::empty().with_setup(DurableStateTestKitPlugin::persistence_setup(&store));
  let actors = ActorTestKit::with_setup("UserValueDropSpec", setup);
  let aggregate = DurableStateBehavior::new("held", Held("state"), on_command);
  let kit = DurableStateBehaviorTestKit::with_settings(
    &actors,
    store,
    aggregate.into_behavior(),
    SerializationSettings::DISABLED,
  );
  body(&actors, kit);
}

#[test]
fn the_command_and_the_state_of_a_result() {
  alone("the_command_and_the_state_of_a_result", || {
    with_aggregate(|_, mut kit| {
      let result = kit.run_command(Command::new(None));
      assert_eq!((result.command().held.0, result.state().0), ("command", "state"));
      let text =
        r#"CommandResult { command: Command { held: Held("command"), reply_to: None }, state: Held("state") }"#;
      assert_eq!(format!("{result:?}"), text);
      assert_eq!(result.clone(), result);
      drops_each(2, || drop(result));
    });
  });
}

#[test]
fn the_command_the_state_and_the_reply_of_a_result() {
  alone("the_command_the_state_and_the_reply_of_a_result", || {
    with_aggregate(|_, mut kit| {
      let result = kit.run_command_with_reply(|reply_to| Command::new(Some(reply_to)));
      assert_eq!((result.command().held.0, result.state().0, result.reply().0), ("command", "state", "reply"));
      assert!(format!("{result:?}").ends_with(r#"state: Held("state") }, reply: Held("reply") }"#), "{result:?}");
      assert_eq!(result.clone(), result);
      drops_each(3, || drop(result));
    });
  });
}

struct Policy(#[expect(dead_code, reason = "only its drop matters")] Held);

impl ProcessingPolicy<JournalOperation> for Policy {
  fn try_process(&self, _: &str, _: &JournalOperation) -> ProcessingResult {
    ProcessingResult::Success
  }
}

/// A counted policy keeps the policy below it (`ProcessingPolicy.scala:93-130`).
#[test]
fn policies_on_top_of_each_other() {
  alone("policies_on_top_of_each_other", || {
    let spec = FraktorSpec::with_setup(
      "UserValueDropSpec",
      ActorSystemSetup::empty().with_setup(PersistenceTestKitPlugin::persistence_setup()),
    );
    let kit = PersistenceTestKit::new(spec.system()).expect("the test kit");
    kit.with_policy(Arc::new(Policy(Held("policy"))));
    for _ in 0..2 {
      let held = Held("condition");
      let cond = move |_: &str, _: &JournalOperation| {
        let held: &Held = &held;
        held.0.is_empty()
      };
      kit.fail_next_n_ops_cond_with(cond, 1, TestKitError::ExpectedFailure);
    }
    drops_each(3, || kit.reset_policy());
  });
}

/// The actor system has ended and refuses the probe for the reply. So nobody calls the function (#4157).
#[test]
fn the_function_that_makes_a_command() {
  alone("the_function_that_makes_a_command", || {
    with_aggregate(|actors, mut kit| {
      actors.system().terminate().await_result(dilated(Duration::from_secs(10)));
      let held = Held("function");
      let make = move |reply_to: ActorRef<Held>| {
        let held: &Held = &held;
        assert_eq!(held.0, "function");
        Command::new(Some(reply_to))
      };
      drops_each(1, || {
        let refused = catch_unwind(AssertUnwindSafe(|| drop(kit.run_command_with_reply(make)))).expect_err("no probe");
        let reason = refused.downcast_ref::<String>().expect("a text");
        assert!(!reason.contains("(expected)"), "the refusal comes out, and not the drop: {reason}");
      });
    });
  });
}
