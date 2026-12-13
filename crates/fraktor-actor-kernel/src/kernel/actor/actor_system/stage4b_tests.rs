// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The red unit tests of stage 4b (design of #234, section 11.13).
//!
//! Each test states one behaviour section 11.13 decides for stage 4b and reads
//! the evidence where section 11.13.12 says it is readable: the public surface
//! first, and the crate-internal suspend count for the one read no public entry
//! exposes (11.13.8). Each one fails on the stage 4a implementation it
//! accompanies.
//!
//! The file is a submodule of `actor_system_value_test`, the crate's test
//! module for `ActorSystem`, so the suspend read reaches the executor through
//! the test-only `stage4b_suspend_counts` helper that module exposes. A child
//! that inherits its parent's strategy is started through the executor's
//! `spawn_named_child`, the entry `ActorContext::actor_of` uses, since no public
//! entry starts a child from outside the parent without a strategy.
//!
//! The scenarios not reached here (the restart count, which the parent's table
//! already keeps, and the two variants of a failure of one run that the stage
//! 4a executor decides without the parent's own run) are left to the
//! implementation's PR, where the behaviour is present; they are not written as
//! tests here because they do not fail on this implementation.

use alloc::{format, string::String, vec, vec::Vec};
use core::{
  any::Any,
  sync::atomic::{AtomicUsize, Ordering},
};
// The declaring module (`actor_system_value_test`) is itself loaded with
// `#[path]`, so `cfg-std-forbid` cannot follow this file back to a `cfg(test)`
// declaration; the `std` uses carry the test-only guard themselves.
#[cfg(test)]
use std::{panic as std_panic, sync::Mutex};

use super::stage4b_suspend_counts;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    logging::{EventSink, LogEvent, LogLevel, LoggersSetup},
    setup::ActorSystemSetup,
    supervision::{ActorError, Directive, FailureCause, RestartWindow, SupervisorStrategy},
    Actor, ActorContext, LoggingSettings, Props,
  },
  message::Message,
  sync::Arc,
  tests::{ChannelBoundary, UnwindCatcher},
};

// The tests on which children a parent's restarts recreate live in a file of
// their own, which reads this file's helpers through `use super::*`.
mod recreate_test;

type Log = Arc<Mutex<Vec<String>>>;

/// The cause name and the message of one recorded event.
type RecordedEvent = (Option<&'static str>, Option<String>);

/// The recorded events, shared with the actor system's sink.
type RecordedEvents = Arc<Mutex<Vec<RecordedEvent>>>;

fn new_log() -> Log {
  Arc::new(Mutex::new(Vec::new()))
}

fn entries(log: &Log) -> Vec<String> {
  log.lock().unwrap().clone()
}

fn counted(log: &Log, text: &str) -> usize {
  entries(log).iter().filter(|entry| entry.as_str() == text).count()
}

/// The places in `seen` that hold `text`, in order.
fn positions(seen: &[String], text: &str) -> Vec<usize> {
  seen.iter().enumerate().filter(|(_, entry)| entry.as_str() == text).map(|(at, _)| at).collect()
}

/// The place of the one entry `text` in `seen`; a missing entry fails the
/// test instead of comparing as nothing.
fn position(seen: &[String], text: &str) -> usize {
  match positions(seen, text).as_slice() {
    | [at] => *at,
    | found => panic!("`{text}` is recorded {} times, not once: {seen:?}", found.len()),
  }
}

fn with_catcher(name: &str) -> ActorSystem {
  let setup =
    ActorSystemSetup::empty().with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off)).with_setup(
      LoggersSetup::defaults().with_loggers(vec![crate::kernel::actor::logging::LoggerSpec::standard_out_logger()]),
    );
  ActorSystem::with_setup_and_failure_catcher(name, Arc::new(ChannelBoundary::new()), setup, Arc::new(UnwindCatcher))
}

/// The suspend counts of the given actors, through the crate-internal mailbox
/// entry section 11.13.8 makes production. A stopped actor answers `None`; the
/// callers make sure their actors are alive.
fn counts_of(system: &mut ActorSystem, targets: &[&ActorRef]) -> Vec<Option<usize>> {
  stage4b_suspend_counts(system, targets)
}

/// Starts a child of `parent` that inherits the strategy `parent` applies to
/// its children (rule 2 of the precedence decided in the comment on #350),
/// through the entry `ActorContext::actor_of` uses. The parent must have
/// handled its `Create`, which registers that strategy.
fn spawn_inheriting(system: &mut ActorSystem, parent: &ActorRef, props: Props, name: &str) -> ActorRef {
  let executor = &system.executor;
  executor.spawn_named_child(parent, props, name).expect("the parent takes a child that inherits its strategy")
}

// ----- a shared worker and parent

/// Records its lifecycle, fails on `boom`, and records what it receives.
struct Worker {
  name: &'static str,
  log: Log,
}

impl Actor for Worker {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(format!("{}:pre_start", self.name));
    Ok(())
  }

  fn pre_restart(&mut self, _: &mut ActorContext<'_>, _: &FailureCause, _: Option<&Message>) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(format!("{}:pre_restart", self.name));
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(format!("{}:post_restart", self.name));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure of {}", self.name);
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.log.lock().unwrap().push(format!("{}:{text}", self.name));
    };
    Ok(())
  }
}

fn worker(name: &'static str, log: &Log) -> Props {
  let log = Arc::clone(log);
  Props::new(move || Worker { name, log: Arc::clone(&log) })
}

/// Records the parent's part of a scenario, fails on `boom`, and carries the
/// strategy the test gives it.
struct Parent {
  name: &'static str,
  log: Log,
  strategy: SupervisorStrategy,
}

impl Actor for Parent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure of {}", self.name);
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.log.lock().unwrap().push(format!("{}:receive:{text}", self.name));
    };
    Ok(())
  }

  fn pre_restart(&mut self, _: &mut ActorContext<'_>, _: &FailureCause, _: Option<&Message>) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(format!("{}:pre_restart", self.name));
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(format!("{}:post_restart", self.name));
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

fn parent(name: &'static str, log: &Log, strategy: SupervisorStrategy) -> Props {
  let log = Arc::clone(log);
  Props::new(move || Parent { name, log: Arc::clone(&log), strategy: strategy.clone() })
}

// ----- failures (design section 11.13.3)

#[test]
fn a_message_to_a_child_under_a_failed_parent_waits_for_the_decision() {
  // Design 11.13.3 item 3, 11.13.12 "失敗" first line and 11.13.18 item 1: a
  // failure suspends the child, so a message sent to the child after the parent
  // failed, before the decision, is handled once, after the parent and the
  // child have restarted. Pekko v2.0.0 `dungeon/FaultHandling.scala`
  // `finishRecreate` restarts the kept child after the parent's `postRestart`
  // (lines 293-294), and the child's mailbox stays suspended until then.
  let log = new_log();
  let mut system = with_catcher("Stage4bSuspendedChild");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let failing = system.downgrade().spawn_child(
    &guardian,
    parent("parent", &log, SupervisorStrategy::default_strategy()),
    Some("parent"),
    SupervisorStrategy::one_for_one(3),
  );
  let child = system.downgrade().spawn_child(
    &failing,
    worker("child", &log),
    Some("child"),
    SupervisorStrategy::default_strategy(),
  );
  system.run_until_idle();

  failing.tell("boom", guardian.clone());
  system.run_one();
  assert!(!system.is_actor_terminated(&failing), "the parent stopped; the scenario needs it to restart");
  // The parent's `Failed` waits in the guardian's mailbox, so this message
  // reaches the child before the decision, behind the child's `Suspend`.
  log.lock().unwrap().clear();
  child.tell("ping", guardian.clone());
  system.run_until_idle();
  let seen = entries(&log);
  assert_eq!(counted(&log, "child:ping"), 1, "the child did not handle the message exactly once: {seen:?}");
  let at = |entry: &str| seen.iter().position(|held| held == entry);
  assert!(at("parent:post_restart").is_some(), "the parent did not restart: {seen:?}");
  assert!(at("child:post_restart").is_some(), "the kept child was not restarted: {seen:?}");
  assert!(
    at("parent:post_restart") < at("child:ping"),
    "the child handled the message before the parent restarted: {seen:?}"
  );
  assert!(
    at("child:post_restart") < at("child:ping"),
    "the child handled the message before its own restart: {seen:?}"
  );
}

#[test]
fn a_failed_parents_own_strategy_does_not_decide_its_own_failure() {
  // Design 11.13.4 "判断するのは親の戦略だけ" and 11.13.18 item 1 (#319): the
  // strategy a failing parent applies to its own children takes no part in
  // the decision for the parent's own failure. Pekko v2.0.0
  // `dungeon/FaultHandling.scala` `handleFailure` runs the deciding actor's own
  // `supervisorStrategy` (lines 313-314), so the panicking decider below never
  // runs: the guardian's default strategy restarts the parent, the parent's
  // restart recreates the child it keeps, and nothing is left suspended.
  let log = new_log();
  let mut system = with_catcher("Stage4bOwnStrategyIsNotAsked");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let failing = system.downgrade().spawn_child(
    &guardian,
    parent("parent", &log, SupervisorStrategy::one_for_one(3).with_decider(|_, _| panic!("simulated decider panic"))),
    Some("parent"),
    SupervisorStrategy::one_for_one(3),
  );
  let child = system.downgrade().spawn_child(
    &failing,
    worker("child", &log),
    Some("child"),
    SupervisorStrategy::default_strategy(),
  );
  system.run_until_idle();
  log.lock().unwrap().clear();

  failing.tell("boom", guardian.clone());
  system.run_until_idle();
  let seen = entries(&log);
  let counts = counts_of(&mut system, &[&guardian, &failing, &child]);
  assert_eq!(
    counts,
    alloc::vec![Some(0), Some(0), Some(0)],
    "the deciding actor, the parent or the child is still suspended: {seen:?}"
  );
  assert_eq!(counted(&log, "parent:pre_restart"), 1, "the parent was not restarted: {seen:?}");
  assert_eq!(counted(&log, "parent:post_restart"), 1, "the parent was not restarted: {seen:?}");
  assert_eq!(counted(&log, "child:post_restart"), 1, "the kept child was not recreated: {seen:?}");
  assert!(!system.is_actor_terminated(&failing));
  assert!(!system.is_actor_terminated(&child));
}

#[test]
fn a_top_level_actor_is_decided_by_the_guardian_not_by_its_own_strategy() {
  // Design 11.13.4 "判断するのは親の戦略だけ" and 11.13.18 item 1 (#332): a
  // top-level actor whose strategy stops its own children is restarted on its
  // own failure. Pekko v2.0.0 decides a top-level failure with the `/user`
  // guardian's strategy (`ActorRefProvider.scala:534`, `:580`), the
  // `defaultStrategy` that restarts on an `Exception`
  // (`actor/FaultHandling.scala:98-100`, `:218-223`). The expectation is the
  // one under Pekko's default `guardian-supervisor-strategy`
  // (`DefaultSupervisorStrategy`); under `StoppingSupervisorStrategy` the
  // top-level actor would be stopped (design 11.13.4; the setting is #335).
  let log = new_log();
  let mut system = with_catcher("Stage4bTopLevelDecidedByGuardian");
  let top =
    system.actor_of(parent("top", &log, SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Stop)));
  system.run_until_idle();
  log.lock().unwrap().clear();

  top.tell("boom", top.clone());
  system.run_until_idle();
  assert!(
    !system.is_actor_terminated(&top),
    "the top-level actor was stopped by its own strategy: {:?}",
    entries(&log)
  );
  assert_eq!(entries(&log), ["top:pre_restart", "top:post_restart"]);
}

#[test]
fn a_child_started_with_a_strategy_is_decided_by_it_under_a_parents_all_for_one() {
  // Rule 1 of the precedence decided in the comment on #350 (design 11.13.4):
  // a child started with a strategy is decided by that strategy, the same as
  // main's `strategy_for` (main `18f6690`, `executor_value.rs:2213-2220`).
  // The deciding parent `middle` is not top-level and applies an all-for-one
  // strategy to its children; the child `a` was started with a one-for-one
  // strategy whose decider stops it. The decider is asked once, `a` is
  // stopped, and its sibling `b` is not taken along.
  let log = new_log();
  let asked = Arc::new(AtomicUsize::new(0));
  let counted_asks = Arc::clone(&asked);
  let mut system = with_catcher("Stage4bStartedWithOverParentAllForOne");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let middle = system.downgrade().spawn_child(
    &guardian,
    parent("middle", &log, SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded)),
    Some("middle"),
    SupervisorStrategy::default_strategy(),
  );
  let failing = system.downgrade().spawn_child(
    &middle,
    worker("a", &log),
    Some("a"),
    SupervisorStrategy::one_for_one(3).with_decider(move |_, _| {
      counted_asks.fetch_add(1, Ordering::SeqCst);
      Directive::Stop
    }),
  );
  let sibling =
    system.downgrade().spawn_child(&middle, worker("b", &log), Some("b"), SupervisorStrategy::default_strategy());
  system.run_until_idle();
  log.lock().unwrap().clear();

  failing.tell("boom", guardian.clone());
  system.run_until_idle();
  let seen = entries(&log);
  assert_eq!(asked.load(Ordering::SeqCst), 1, "the strategy the child was started with was not asked: {seen:?}");
  assert!(system.is_actor_terminated(&failing), "the child was not stopped by its own strategy: {seen:?}");
  assert!(!system.is_actor_terminated(&sibling), "the sibling was stopped along with the child: {seen:?}");
  assert!(!system.is_actor_terminated(&middle));
  assert_eq!(seen, Vec::<String>::new(), "a restart ran where the child's strategy stops it");
}

#[test]
fn a_child_started_with_a_strategy_is_decided_by_it_over_the_parents_decider() {
  // Rule 1 of the precedence decided in the comment on #350 (design 11.13.4):
  // a child started with a strategy is decided by that strategy, the same as
  // main's `strategy_for` (main `18f6690`, `executor_value.rs:2213-2220`).
  // The deciding parent `middle` is not top-level and applies a one-for-one
  // strategy with a decider that restarts; the child `a` was started with a
  // decider that stops it. Only the child's decider is asked, and `a` is
  // stopped.
  let log = new_log();
  let parent_asked = Arc::new(AtomicUsize::new(0));
  let counted_parent_asks = Arc::clone(&parent_asked);
  let child_asked = Arc::new(AtomicUsize::new(0));
  let counted_child_asks = Arc::clone(&child_asked);
  let mut system = with_catcher("Stage4bStartedWithOverParentDecider");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let middle = system.downgrade().spawn_child(
    &guardian,
    parent(
      "middle",
      &log,
      SupervisorStrategy::one_for_one(3).with_decider(move |_, _| {
        counted_parent_asks.fetch_add(1, Ordering::SeqCst);
        Directive::Restart
      }),
    ),
    Some("middle"),
    SupervisorStrategy::default_strategy(),
  );
  let child = system.downgrade().spawn_child(
    &middle,
    worker("a", &log),
    Some("a"),
    SupervisorStrategy::one_for_one(3).with_decider(move |_, _| {
      counted_child_asks.fetch_add(1, Ordering::SeqCst);
      Directive::Stop
    }),
  );
  system.run_until_idle();
  log.lock().unwrap().clear();

  child.tell("boom", guardian.clone());
  system.run_until_idle();
  let seen = entries(&log);
  assert_eq!(parent_asked.load(Ordering::SeqCst), 0, "the parent's decider decided a child started with a strategy");
  assert_eq!(child_asked.load(Ordering::SeqCst), 1, "the strategy the child was started with was not asked: {seen:?}");
  assert!(system.is_actor_terminated(&child), "the child was not stopped by its own strategy: {seen:?}");
  assert!(!system.is_actor_terminated(&middle));
  assert_eq!(seen, Vec::<String>::new(), "a restart ran where the child's strategy stops it");
}

#[test]
fn a_child_started_with_a_strategy_without_a_decider_is_decided_by_it() {
  // Rule 1 of the precedence decided in the comment on #350 (design 11.13.4)
  // holds for a strategy without a decider of its own as well: main's
  // `strategy_for` (main `18f6690`, `executor_value.rs:2213-2220`) chooses by
  // whether the child inherited, not by whether the strategy carries a decider.
  // The deciding parent `middle` is not top-level and applies an all-for-one
  // strategy whose decider stops; the child `a` was started with a plain
  // one-for-one strategy, whose default decider restarts it. The parent's
  // decider is not asked, only `a` restarts, and its sibling `b` is not taken
  // along. On main the parent's decider is asked 0 times, `b` restarts 0 times
  // and `a` restarts once.
  let log = new_log();
  let parent_asked = Arc::new(AtomicUsize::new(0));
  let counted_parent_asks = Arc::clone(&parent_asked);
  let mut system = with_catcher("Stage4bStartedWithoutDecider");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let middle = system.downgrade().spawn_child(
    &guardian,
    parent(
      "middle",
      &log,
      SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded).with_decider(move |_, _| {
        counted_parent_asks.fetch_add(1, Ordering::SeqCst);
        Directive::Stop
      }),
    ),
    Some("middle"),
    SupervisorStrategy::default_strategy(),
  );
  let failing =
    system.downgrade().spawn_child(&middle, worker("a", &log), Some("a"), SupervisorStrategy::one_for_one(3));
  let sibling =
    system.downgrade().spawn_child(&middle, worker("b", &log), Some("b"), SupervisorStrategy::default_strategy());
  system.run_until_idle();
  log.lock().unwrap().clear();

  failing.tell("boom", guardian.clone());
  system.run_until_idle();
  let seen = entries(&log);
  assert_eq!(
    parent_asked.load(Ordering::SeqCst),
    0,
    "the parent's decider decided a child started with a strategy: {seen:?}"
  );
  assert_eq!(seen, ["a:pre_restart", "a:post_restart"], "only the child should restart, once, by its own strategy");
  assert!(!system.is_actor_terminated(&failing), "the child was stopped by the parent's decider: {seen:?}");
  assert!(!system.is_actor_terminated(&sibling), "the sibling was stopped along with the child: {seen:?}");
  assert!(!system.is_actor_terminated(&middle));
}

#[test]
fn a_child_started_with_an_all_for_one_strategy_takes_its_siblings_along() {
  // Rule 1 of the precedence decided in the comment on #350 (design 11.13.4)
  // with the reach of the strategy the child was started with: a child started
  // with an all-for-one strategy under a parent that is not top-level is
  // decided by that strategy, and its restart takes the siblings along, as
  // main's `strategy_for` and `apply_all_for_one` do (main `18f6690`). The
  // deciding parent `middle` applies a one-for-one strategy whose decider
  // stops; `a` was started with an all-for-one strategy whose decider
  // restarts, and its sibling `b` with the default strategy. Only `a`'s decider
  // is asked, once, and both `a` and `b` restart (11.13.18 item 9.3).
  let log = new_log();
  let parent_asked = Arc::new(AtomicUsize::new(0));
  let counted_parent_asks = Arc::clone(&parent_asked);
  let child_asked = Arc::new(AtomicUsize::new(0));
  let counted_child_asks = Arc::clone(&child_asked);
  let mut system = with_catcher("Stage4bStartedWithAllForOne");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let middle = system.downgrade().spawn_child(
    &guardian,
    parent(
      "middle",
      &log,
      SupervisorStrategy::one_for_one(3).with_decider(move |_, _| {
        counted_parent_asks.fetch_add(1, Ordering::SeqCst);
        Directive::Stop
      }),
    ),
    Some("middle"),
    SupervisorStrategy::default_strategy(),
  );
  let failing = system.downgrade().spawn_child(
    &middle,
    worker("a", &log),
    Some("a"),
    SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded).with_decider(move |_, _| {
      counted_child_asks.fetch_add(1, Ordering::SeqCst);
      Directive::Restart
    }),
  );
  let sibling =
    system.downgrade().spawn_child(&middle, worker("b", &log), Some("b"), SupervisorStrategy::default_strategy());
  system.run_until_idle();
  log.lock().unwrap().clear();

  failing.tell("boom", guardian.clone());
  system.run_until_idle();
  let seen = entries(&log);
  assert_eq!(parent_asked.load(Ordering::SeqCst), 0, "the parent's decider decided a child started with a strategy");
  assert_eq!(child_asked.load(Ordering::SeqCst), 1, "the strategy the child was started with was not asked: {seen:?}");
  for text in ["a:pre_restart", "a:post_restart", "b:pre_restart", "b:post_restart"] {
    assert_eq!(
      counted(&log, text),
      1,
      "`{text}` is not recorded once: the restart did not reach every sibling: {seen:?}"
    );
  }
  assert!(!system.is_actor_terminated(&failing));
  assert!(!system.is_actor_terminated(&sibling));
  assert!(!system.is_actor_terminated(&middle));
}

#[test]
fn a_decider_panic_on_a_childs_failure_makes_the_parent_fail() {
  // Design 11.13.3 item 4 and 11.13.4 (a decider's panic is the `Escalate` of
  // a parent without an instance): the decider runs in the parent's run for the
  // child's `Failed`, so its panic is the parent's own failure and the
  // guardian restarts the parent. Stage 4a runs the decider in the executor's
  // `finish_run`, where a panic is handled without failing the parent, so the
  // parent does not restart. The child is started without a strategy, so it
  // inherits the parent's and the parent's decider decides its failure (rule 2
  // of the precedence decided in the comment on #350).
  let log = new_log();
  let mut system = with_catcher("Stage4bPerpetrator");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let failing = system.downgrade().spawn_child(
    &guardian,
    parent("parent", &log, SupervisorStrategy::one_for_one(3).with_decider(|_, _| panic!("simulated decider panic"))),
    Some("parent"),
    SupervisorStrategy::one_for_one(3),
  );
  system.run_until_idle();
  let child = spawn_inheriting(&mut system, &failing, worker("child", &log), "child");
  system.run_until_idle();
  let before = counted(&log, "parent:pre_restart");

  let outcome = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| {
    child.tell("boom", guardian.clone());
    system.run_until_idle();
  }));
  assert!(outcome.is_ok(), "the decider panic escaped the catcher");
  assert!(
    counted(&log, "parent:pre_restart") > before,
    "the decider's panic did not become the parent's failure: the parent was not restarted"
  );
}

#[test]
fn a_child_terminated_hook_failure_makes_the_parent_fail() {
  // Design 11.13.3, the "子の終了のフックの失敗" row, and 11.13.4: the hook's
  // failure becomes the parent's failure, and the guardian restarts the parent.
  // Stage 4a only publishes the hook's failure.
  let log = new_log();
  let mut system = with_catcher("Stage4bHookFailure");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let failing = system.downgrade().spawn_child(
    &guardian,
    parent(
      "parent",
      &log,
      SupervisorStrategy::one_for_one(3).with_child_terminated(|_context, _child, _siblings| {
        panic!("simulated hook failure");
      }),
    ),
    Some("parent"),
    SupervisorStrategy::one_for_one(3),
  );
  let kid =
    system.downgrade().spawn_child(&failing, worker("kid", &log), Some("kid"), SupervisorStrategy::default_strategy());
  system.run_until_idle();

  system.stop(&kid);
  system.run_until_idle();
  assert!(counted(&log, "parent:pre_restart") >= 1, "the hook failure did not restart the parent");
}

// ----- decisions (design section 11.13.4)

#[test]
fn a_failed_child_is_decided_in_the_parents_run_not_the_childs() {
  // Design 11.13.12 "判断" first line and "1 手ずつの順" (2): the parent decides
  // after the child's run has returned, so the child's `pre_restart` cannot
  // run before the decision. The parent and the child record in one log; stage
  // 4a's executor decides after the child's run in the same `run_one` and the
  // child restarts before the parent's run. The child is started without a
  // strategy, so it inherits the parent's and the parent's counting decider
  // decides its failure (rule 2 of the precedence decided in the comment on
  // #350).
  let log = new_log();
  let decided = Arc::new(AtomicUsize::new(0));
  let mut system = with_catcher("Stage4bDecideInParent");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let failing = system.downgrade().spawn_child(
    &guardian,
    parent(
      "parent",
      &log,
      SupervisorStrategy::one_for_one(3).with_decider({
        let decided = Arc::clone(&decided);
        move |_, _| {
          decided.fetch_add(1, Ordering::SeqCst);
          Directive::Restart
        }
      }),
    ),
    Some("parent"),
    SupervisorStrategy::one_for_one(3),
  );
  system.run_until_idle();
  let child = spawn_inheriting(&mut system, &failing, worker("child", &log), "child");
  system.run_until_idle();
  log.lock().unwrap().clear();

  child.tell("boom", failing.clone());
  // One `run_one` must not take the child's failing run, the parent's decision
  // and the child's restart together. Stage 4a decides inside the executor as
  // the child's run returns, so the child restarts before the parent runs.
  let ran = system.run_one();
  assert!(ran, "the child's failing run did not run");
  let seen = entries(&log);
  assert_eq!(decided.load(Ordering::SeqCst), 0, "the parent decided before its own run had the `Failed`: {seen:?}");
  assert_eq!(counted(&log, "child:pre_restart"), 0, "the child restarted before the parent decided: {seen:?}");

  // The decision still comes, in the parent's run: the parent's counting
  // decider is asked exactly once and the child restarts.
  system.run_until_idle();
  let seen = entries(&log);
  assert_eq!(decided.load(Ordering::SeqCst), 1, "the parent's decider was not asked once for the child: {seen:?}");
  assert_eq!(seen, ["child:pre_restart", "child:post_restart"], "the child did not restart after the decision");
}

// ----- all-for-one (design section 11.13.5)

/// A worker whose `pre_start` and `post_restart` record their order.
struct LateStarter {
  name: &'static str,
  log: Log,
}

impl Actor for LateStarter {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(format!("{}:pre_start", self.name));
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(format!("{}:post_restart", self.name));
    // The default `post_restart` runs `pre_start`; keep that so the sibling
    // records its second `pre_start`, as the `Create`-then-`Recreate` assembly
    // of section 11.13.5 does.
    self.pre_start(context)?;
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure of {}", self.name);
    Ok(())
  }
}

fn late_starter(name: &'static str, log: &Log) -> Props {
  let log = Arc::clone(log);
  Props::new(move || LateStarter { name, log: Arc::clone(&log) })
}

#[test]
fn an_all_for_one_restart_restarts_a_sibling_that_has_not_started() {
  // Design 11.13.5, the "まだ最初の `Create` を処理していない" row, and #254
  // comment 2: a sibling that has not handled its `Create` receives `Create`,
  // `Suspend`, `Recreate`, runs `pre_start` twice and `post_restart` once, and
  // counts one restart. Stage 4a leaves it to its `Create`, so it starts once
  // and post_restarts never.
  let log = new_log();
  let mut system = with_catcher("Stage4bAllForOneNotStarted");
  let failing = system.actor_of(parent("failing", &log, SupervisorStrategy::all_for_one(2, RestartWindow::Unbounded)));
  let a = system.downgrade().spawn_child(
    &failing,
    late_starter("a", &log),
    Some("a"),
    SupervisorStrategy::default_strategy(),
  );
  let b = system.downgrade().spawn_child(
    &failing,
    late_starter("b", &log),
    Some("b"),
    SupervisorStrategy::default_strategy(),
  );
  // Neither `a` nor `b` has run when `a` fails, so `b` is still waiting for its
  // `Create` when the all-for-one decision restarts it.
  a.tell("boom", failing.clone());
  system.run_until_idle();
  assert_eq!(
    counted(&log, "b:post_restart"),
    1,
    "the sibling that had not started did not restart: {:?}",
    entries(&log)
  );
  assert_eq!(counted(&log, "b:pre_start"), 2, "the sibling started once, exactly as its own `Create` does");
  assert!(!system.is_actor_terminated(&b));
}

// ----- recreate while waiting (design section 11.13.8)

/// Starts a grandchild and stops it in `pre_restart`, so its restart waits for
/// the grandchild.
struct WaitsForItsChild {
  log: Log,
  child: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for WaitsForItsChild {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Ok(grandchild) = context.actor_of(Props::new(|| Leaf), "grandchild") {
      *self.child.lock().unwrap() = Some(grandchild);
    }
    self.log.lock().unwrap().push(String::from("child:pre_start"));
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _: &FailureCause,
    _: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(String::from("child:pre_restart"));
    if let Some(grandchild) = self.child.lock().unwrap().clone() {
      context.stop(&grandchild);
    };
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(String::from("child:post_restart"));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure of the waiting child");
    Ok(())
  }
}

struct Leaf;

impl Actor for Leaf {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn a_recreate_delivered_while_the_actor_waits_for_children_runs_after_the_wait() {
  // Design 11.13.8 "子を待つ間の `Recreate`", #254 comment 1, and the Quint run
  // `aRecreateWhileWaitingForChildrenRunsAfterTheWaitTest`: an actor that is
  // waiting for its children keeps each `Recreate` and handles them after the
  // wait, so it restarts twice and the recovery does not nest. Under all-for-one
  // the second `Recreate` reaches the waiting child from a sibling's failure.
  // Stage 4a drops the `Recreate` for a waiting actor, so `post_restart` runs
  // once. The child and its sibling are started without a strategy, so they
  // inherit the parent's all-for-one (rule 2 of the precedence decided in the
  // comment on #350), which takes both of them along.
  let log = new_log();
  let mut system = with_catcher("Stage4bKeptRecreate");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let failing = system.downgrade().spawn_child(
    &guardian,
    parent(
      "parent",
      &log,
      SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded).with_decider(|_, _| Directive::Restart),
    ),
    Some("parent"),
    SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded),
  );
  system.run_until_idle();
  let child = spawn_inheriting(
    &mut system,
    &failing,
    Props::new({
      let log = Arc::clone(&log);
      move || WaitsForItsChild { log: Arc::clone(&log), child: Arc::new(Mutex::new(None)) }
    }),
    "child",
  );
  let sibling = spawn_inheriting(&mut system, &failing, worker("sibling", &log), "sibling");
  system.run_until_idle();
  log.lock().unwrap().clear();

  // `child` fails, stops its grandchild in `pre_restart` and waits for it. While
  // it waits, `sibling` fails; the all-for-one decision sends the waiting child
  // a second `Recreate`, which is kept until the wait ends.
  child.tell("boom", failing.clone());
  system.run_one();
  sibling.tell("boom", failing.clone());
  system.run_until_idle();
  assert_eq!(
    counted(&log, "child:post_restart"),
    2,
    "a `Recreate` that reached a waiting child was dropped instead of kept: {:?}",
    entries(&log)
  );
}

// ----- survivors (design section 11.13.6, the marshal's decision A)

/// A parent that keeps its child on restart.
struct KeepsItsChild {
  log: Log,
}

impl Actor for KeepsItsChild {
  fn pre_restart(&mut self, _: &mut ActorContext<'_>, _: &FailureCause, _: Option<&Message>) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(String::from("parent:pre_restart"));
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(String::from("parent:post_restart"));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure of the keeping parent");
    Ok(())
  }
}

#[test]
fn a_parents_restart_recreates_the_children_it_keeps() {
  // Design 11.13.6 `finishRecreate` item 4 with decision A: every failure of a
  // parent, not only a `Kill`, restarts the children it keeps. Stage 4a
  // restarts survivors only after a `Kill`, so the child stays as it is.
  let log = new_log();
  let mut system = with_catcher("Stage4bSurvivors");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let failing = system.downgrade().spawn_child(
    &guardian,
    Props::new({
      let log = Arc::clone(&log);
      move || KeepsItsChild { log: Arc::clone(&log) }
    }),
    Some("parent"),
    SupervisorStrategy::one_for_one(3),
  );
  let child = system.downgrade().spawn_child(
    &failing,
    worker("child", &log),
    Some("child"),
    SupervisorStrategy::default_strategy(),
  );
  system.run_until_idle();
  log.lock().unwrap().clear();

  failing.tell("boom", guardian.clone());
  system.run_until_idle();
  assert_eq!(
    counted(&log, "child:post_restart"),
    1,
    "a kept child was not recreated after its parent's restart: {:?}",
    entries(&log)
  );
  assert!(!system.is_actor_terminated(&child));
}

// ----- creation under a suspended parent (design section 11.13.7)

/// Creates a child from `pre_restart`, which runs under a suspended parent.
struct CreatesFromPreRestart {
  log: Log,
  created: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for CreatesFromPreRestart {
  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _: &FailureCause,
    _: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(String::from("parent:pre_restart"));
    if let Ok(late) = context.actor_of(worker("late", &self.log), "late") {
      *self.created.lock().unwrap() = Some(late);
    };
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(String::from("parent:post_restart"));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure of the creating parent");
    Ok(())
  }
}

#[test]
fn a_child_created_under_a_suspended_parent_receives_the_parents_suspend() {
  // Design 11.13.7 "suspend された親の下での子の生成" (`Children.scala:340`),
  // 11.13.12 "生成" first line, 11.13.6 (the survivors are taken at the start
  // of the second half) and 11.13.18 item 9.1: a child created under a
  // suspended parent gets a `Suspend` behind its `Create` for each suspend the
  // parent holds, so it does not handle a normal message before the parent's
  // decision. A child the parent creates in its `pre_restart` is among the
  // survivors of Pekko v2.0.0's `finishRecreate`
  // (`dungeon/FaultHandling.scala:280` takes `children` after `preRestart`), so
  // the parent's second half restarts it (`:293-294`), and that `Recreate`
  // answers the inherited `Suspend`: the child handles `Create`, `Suspend` and
  // `Recreate`, restarts once, and is no longer suspended once the parent has
  // restarted. Stage 4a creates it without the `Suspend`; PR #300 at `65c9ee1`
  // leaves it out of the survivors, so it stays suspended for good and never
  // handles a normal message (the pre-merge reading of PR #300, item 1).
  let log = new_log();
  let mut system = with_catcher("Stage4bSuspendInheritance");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let created = Arc::new(Mutex::new(None));
  let failing = system.downgrade().spawn_child(
    &guardian,
    Props::new({
      let log = Arc::clone(&log);
      let created = Arc::clone(&created);
      move || CreatesFromPreRestart { log: Arc::clone(&log), created: Arc::clone(&created) }
    }),
    Some("parent"),
    SupervisorStrategy::one_for_one(3),
  );
  system.run_until_idle();
  log.lock().unwrap().clear();
  // The guardian restarts the parent, whose `pre_restart` creates `late`
  // while the parent is suspended.
  failing.tell("boom", guardian.clone());
  system.run_until_idle();
  assert_eq!(counted(&log, "parent:post_restart"), 1, "the parent did not restart: {:?}", entries(&log));
  let late = created.lock().unwrap().clone().expect("the parent created its child from `pre_restart`");
  assert_eq!(
    counted(&log, "late:pre_restart"),
    1,
    "the child created in `pre_restart` was not restarted by the parent's second half: {:?}",
    entries(&log)
  );
  assert_eq!(counted(&log, "late:post_restart"), 1, "the child did not restart once: {:?}", entries(&log));
  let counts = counts_of(&mut system, &[&failing, &late]);
  assert_eq!(
    counts,
    alloc::vec![Some(0), Some(0)],
    "the parent's restart left the parent or the child created in `pre_restart` suspended: {:?}",
    entries(&log)
  );

  late.tell("ping", guardian.clone());
  system.run_until_idle();
  let seen = entries(&log);
  assert_eq!(counted(&log, "late:ping"), 1, "the child created in `pre_restart` takes no normal message: {seen:?}");
  assert!(
    position(&seen, "late:pre_start") < position(&seen, "late:post_restart")
      && position(&seen, "late:post_restart") < position(&seen, "late:ping"),
    "the child did not start, restart and then handle `ping`, in that order: {seen:?}"
  );
}

// ----- post_restart failures (design section 11.13.6)

/// An actor whose `post_restart` fails.
struct FailsPostRestart {
  log: Log,
}

impl Actor for FailsPostRestart {
  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(String::from("parent:post_restart"));
    panic!("simulated failure of post_restart");
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure of the post_restart actor");
    Ok(())
  }
}

#[test]
fn an_actor_whose_post_restart_fails_stops_before_deciding_a_kept_failed() {
  // Design 11.13.6 "3 が失敗したとき" item 3 ("その実行の中で `Terminate` の処理
  // を行う") and 11.13.12 "post_restart の失敗" first line: an actor with a kept
  // `Failed` whose `post_restart` fails stops in that run without deciding the
  // kept `Failed`. Stage 4a neither keeps the `Failed` nor stops the actor when
  // `post_restart` fails.
  let log = new_log();
  let decisions = Arc::new(AtomicUsize::new(0));
  let mut system = with_catcher("Stage4bPostRestartFails");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let failing = system.downgrade().spawn_child(
    &guardian,
    Props::new({
      let log = Arc::clone(&log);
      move || FailsPostRestart { log: Arc::clone(&log) }
    }),
    Some("parent"),
    SupervisorStrategy::one_for_one(3).with_decider({
      let decisions = Arc::clone(&decisions);
      move |_, _| {
        decisions.fetch_add(1, Ordering::SeqCst);
        Directive::Restart
      }
    }),
  );
  let _child =
    system.downgrade().spawn_child(&failing, worker("child", &log), Some("child"), SupervisorStrategy::one_for_one(3));
  system.run_until_idle();
  log.lock().unwrap().clear();
  let before = decisions.load(Ordering::SeqCst);

  failing.tell("boom", guardian.clone());
  system.run_until_idle();
  assert!(counted(&log, "parent:post_restart") >= 1, "the parent did not restart: {:?}", entries(&log));
  assert!(system.is_actor_terminated(&failing), "the actor whose `post_restart` failed did not stop in that run");
  assert_eq!(
    decisions.load(Ordering::SeqCst),
    before,
    "the kept `Failed` was decided after the `post_restart` failure"
  );
}

// ----- child-terminated hook failures (design section 11.13.3, two publishes)

#[test]
fn a_child_terminated_hook_failure_publishes_twice_with_the_two_causes() {
  // Design 11.13.3, the two-publish table: the first publish names
  // `IllegalStateException("handleChildTerminated failed")`, the second the
  // original failure. Stage 4a publishes only the first.
  let events: RecordedEvents = Arc::new(Mutex::new(Vec::<RecordedEvent>::new()));
  let log = new_log();
  let mut system = with_catcher("Stage4bHookPublishesTwice");
  system.set_event_sink(Arc::new(RecordingSink { events: Arc::clone(&events) }));
  let failing = system.actor_of(parent(
    "parent",
    &log,
    SupervisorStrategy::one_for_one(3).with_child_terminated(|_context, _child, _siblings| {
      panic!("simulated hook failure");
    }),
  ));
  let kid =
    system.downgrade().spawn_child(&failing, worker("kid", &log), Some("kid"), SupervisorStrategy::default_strategy());
  system.run_until_idle();
  system.stop(&kid);
  system.run_until_idle();
  let published = events.lock().unwrap().clone();
  assert_eq!(
    published
      .iter()
      .filter(|(cause, message): &&(Option<&'static str>, Option<String>)| {
        cause == &Some("IllegalStateException") && message.as_deref() == Some("handleChildTerminated failed")
      })
      .count(),
    1,
    "the first publish is not the `handleChildTerminated failed` one: {published:?}"
  );
  assert_eq!(
    published.len(),
    2,
    "the hook failure was not published twice (the hook failure, then the parent's failure): {published:?}"
  );
}

/// Records the cause name and the message of every event it is given.
struct RecordingSink {
  events: RecordedEvents,
}

impl EventSink for RecordingSink {
  fn publish(&self, event: &dyn LogEvent) {
    let cause = event.cause_name().and_then(|cause| KNOWN_CAUSES.iter().copied().find(|known| *known == cause));
    self.events.lock().unwrap().push((cause, event.message().map(String::from)));
  }

  fn into_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
    self
  }
}

// The cause names the events of this file can carry, as `&'static str` so the
// recording sink can keep them past the publish call.
const KNOWN_CAUSES: [&str; 5] =
  ["IllegalStateException", "&str", "ActorInitializationException", "ActorKilledException", "alloc::string::String"];
