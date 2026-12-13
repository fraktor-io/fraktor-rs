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

//! The stage 4b unit tests on which children a parent's restarts recreate,
//! and on the suspends those `Recreate`s answer (design of #234, sections
//! 11.13.3, 11.13.6 and 11.13.7, and 11.13.18 item 9).
//!
//! A submodule of `stage4b_tests`, whose actors, helpers and suspend read it
//! uses.

use super::*;
use crate::kernel::actor::supervision::FailureCause;
use crate::kernel::{actor::actor_system::FatalErrorSettings, actor::setup::ActorSystemSetup};
use alloc::{string::String, vec::Vec};

use crate::kernel::actor::logging::LogLevel;
use crate::kernel::actor::logging::LoggersSetup;
use crate::kernel::actor::supervision;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::LoggingSettings;
/// Like `with_catcher`, but a panic that escapes the catcher terminates the
/// system instead of exiting the test process.
use alloc::vec;
fn with_catcher_without_exit(name: &str) -> ActorSystem {
  let setup = ActorSystemSetup::empty()
    .with_setup(FatalErrorSettings::new(false))
    .with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off))
    .with_setup(
      LoggersSetup::defaults().with_loggers(vec![crate::kernel::actor::logging::LoggerSpec::standard_out_logger()]),
    );
  ActorSystem::with_setup_and_failure_catcher(name, Arc::new(ChannelBoundary::new()), setup, Arc::new(UnwindCatcher))
}

// ----- a second failure while failed (design section 11.13.3)

/// A parent that starts the children `c` and `d` in `pre_start`, keeps them
/// across its restarts, and applies to them a strategy whose decider and
/// child-terminated hook both panic.
struct FailsTwice {
  log: Log,
  kids: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for FailsTwice {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    for name in ["c", "d"] {
      let kid = context.actor_of(worker(name, &self.log), name).expect("the parent takes its child");
      self.kids.lock().unwrap().push(kid);
    }
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(String::from("p:pre_restart"));
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(String::from("p:post_restart"));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(3)
      .with_decider(|_, _| panic!("simulated decider panic"))
      .with_child_terminated(|_context, _child, _siblings| panic!("simulated hook failure"))
  }
}

#[test]
fn a_second_failure_while_failed_suspends_the_first_perpetrator_too() {
  // Design 11.13.3 "失敗中にもう一度失敗したとき" and 11.13.18 item 9.2. Pekko
  // v2.0.0's `handleInvokeFailure` (`dungeon/FaultHandling.scala:216-225`)
  // leaves out of `suspendChildren` only the child it records as the
  // perpetrator in this very failure; a failure of an actor that has already
  // failed records nothing and suspends every child. `p` fails first on its
  // decider's panic over `Failed(c)`, which records `c` and leaves it out, and
  // then, still failed, on its child-terminated hook's panic over `d`, which
  // suspends `c` as well. So `c` holds two suspends, its own failure's and
  // `p`'s second one, and they pair with the two `Recreate`s `p`'s two restarts
  // send it (`:293-294`): `c` restarts twice, after `p`'s first and second
  // restart, and takes no normal message before its second restart. PR #300 at
  // `65c9ee1` leaves `c` out of the second suspend too, so the second
  // `Recreate` reaches `c` unsuspended and the debug assertion of
  // `fault_recreate` fails (the pre-merge reading of PR #300, item 2).
  let log = new_log();
  let kids = Arc::new(Mutex::new(Vec::new()));
  let mut system = with_catcher("Stage4bSecondFailureWhileFailed");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let failing = system.downgrade().spawn_child(
    &guardian,
    Props::new({
      let log = Arc::clone(&log);
      let kids = Arc::clone(&kids);
      move || FailsTwice { log: Arc::clone(&log), kids: Arc::clone(&kids) }
    }),
    Some("p"),
    SupervisorStrategy::default_strategy(),
  );
  system.run_until_idle();
  let (c, d) = {
    let kids = kids.lock().unwrap();
    assert_eq!(kids.len(), 2, "the parent did not start its two children");
    (kids[0].clone(), kids[1].clone())
  };
  log.lock().unwrap().clear();

  // `c` takes `boom` and fails, and its `Failed` waits at `p`; `m` stays in
  // `c`'s mailbox behind the failure. `d`'s end then reaches `p` behind
  // `Failed(c)`.
  c.tell("boom", guardian.clone());
  c.tell("m", guardian.clone());
  assert!(system.run_one(), "`c` did not take its `boom`");
  system.stop(&d);
  system.run_until_idle();
  c.tell("ping", guardian.clone());
  system.run_until_idle();

  let seen = entries(&log);
  for (text, times) in [("p:pre_restart", 2), ("p:post_restart", 2), ("c:pre_restart", 2), ("c:post_restart", 2)] {
    assert_eq!(counted(&log, text), times, "`{text}` is not recorded {times} times: {seen:?}");
  }
  let parent_restarts = positions(&seen, "p:post_restart");
  let child_restarts = positions(&seen, "c:pre_restart");
  for (parent_restart, child_restart) in parent_restarts.iter().zip(&child_restarts) {
    assert!(parent_restart < child_restart, "`c` restarted before the restart of `p` that sends it: {seen:?}");
  }
  let last_child_restart = positions(&seen, "c:post_restart")[1];
  assert!(last_child_restart < position(&seen, "c:m"), "`c` took a normal message before its second restart: {seen:?}");
  assert!(position(&seen, "c:m") < position(&seen, "c:ping"), "`c` did not take `m`, then `ping`: {seen:?}");
  assert_eq!(
    counts_of(&mut system, &[&guardian, &failing, &c]),
    alloc::vec![Some(0), Some(0), Some(0)],
    "a suspend was left unanswered: {seen:?}"
  );
}

// ----- a child created while the restart waits (design section 11.13.6)

/// A parent that starts `x` in `pre_start` and stops it in `pre_restart`, so
/// its restart waits for `x`. Before it stops `x`, `pre_restart` sends `tick`
/// to `marker`, which gives the test a normal message to stop `run_one` at
/// while the restart waits.
struct WaitsInItsRestart {
  log: Log,
  waited_for: Arc<Mutex<Option<ActorRef>>>,
  marker: ActorRef,
}

impl Actor for WaitsInItsRestart {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let x = context.actor_of(Props::new(|| Leaf), "x").expect("the parent takes `x`");
    *self.waited_for.lock().unwrap() = Some(x);
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(String::from("parent:pre_restart"));
    self.marker.tell("tick", context.self_ref());
    if let Some(x) = self.waited_for.lock().unwrap().take() {
      context.stop(&x);
    };
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(String::from("parent:post_restart"));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure of the waiting parent");
    Ok(())
  }
}

#[test]
fn a_child_created_while_the_restart_waits_is_restarted_with_the_survivors() {
  // Design 11.13.6, the second half's item 1 ("待つ間に作られた子は含む"), and
  // 11.13.18 item 9.4: Pekko v2.0.0's `finishRecreate` takes the survivors
  // when the wait has ended (`dungeon/FaultHandling.scala:280`), so a child
  // started under the parent while its restart waits for `x` is among them and
  // is restarted by the second half (`:293-294`). It was started under the
  // suspended parent, so that `Recreate` answers its inherited `Suspend`, and
  // it handles a normal message afterwards.
  let log = new_log();
  let waited_for = Arc::new(Mutex::new(None));
  let mut system = with_catcher("Stage4bCreatedWhileWaiting");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let marker = system.actor_of(worker("marker", &log));
  let failing = system.downgrade().spawn_child(
    &guardian,
    Props::new({
      let log = Arc::clone(&log);
      let waited_for = Arc::clone(&waited_for);
      move || WaitsInItsRestart { log: Arc::clone(&log), waited_for: Arc::clone(&waited_for), marker: marker.clone() }
    }),
    Some("parent"),
    SupervisorStrategy::one_for_one(3),
  );
  system.run_until_idle();
  log.lock().unwrap().clear();

  // The parent takes `boom` and fails. The next `run_one` runs the guardian's
  // decision and the parent's first half, which sends `tick` and then stops
  // `x`, and stops at `marker`'s `tick`, before `x` has ended: the restart
  // still waits when `y` is started under the parent.
  failing.tell("boom", guardian.clone());
  assert!(system.run_one(), "the parent did not take its `boom`");
  assert!(system.run_one(), "`marker` did not take `tick`");
  assert_eq!(entries(&log), ["parent:pre_restart", "marker:tick"], "the restart is not waiting for `x`");
  let y = spawn_inheriting(&mut system, &failing, worker("y", &log), "y");
  system.run_until_idle();
  let seen = entries(&log);
  assert_eq!(counted(&log, "parent:post_restart"), 1, "the parent did not restart: {seen:?}");
  assert_eq!(counted(&log, "y:pre_restart"), 1, "the second half did not restart `y`: {seen:?}");
  assert_eq!(counted(&log, "y:post_restart"), 1, "the second half did not restart `y`: {seen:?}");
  assert!(
    position(&seen, "parent:post_restart") < position(&seen, "y:pre_restart"),
    "`y` restarted before the parent's second half: {seen:?}"
  );
  assert_eq!(
    counts_of(&mut system, &[&failing, &y]),
    alloc::vec![Some(0), Some(0)],
    "the restart left the parent or `y` suspended: {seen:?}"
  );

  y.tell("ping", guardian.clone());
  system.run_until_idle();
  let seen = entries(&log);
  assert!(
    position(&seen, "y:post_restart") < position(&seen, "y:ping"),
    "`y` did not take `ping` after its restart: {seen:?}"
  );
}

// ----- children the new instance starts (design section 11.13.6)

/// Starts a child in `post_restart` and sends it `ping`, so the child is
/// created after the second half has resumed the suspend it answered.
struct StartsChildAfterRestart {
  log: Log,
  born: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for StartsChildAfterRestart {
  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(String::from("parent:post_restart"));
    let child = context.actor_of(worker("born", &self.log), "born").expect("the new instance takes `born`");
    child.tell("ping", context.self_ref());
    *self.born.lock().unwrap() = Some(child);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure of the restarting parent");
    Ok(())
  }
}

#[test]
fn a_child_created_in_the_new_instances_post_restart_does_not_take_the_answered_suspend() {
  // Design 11.13.6, the second half's items 2 and 3 ("suspend を 1 つ解き…
  // 新しいインスタンスを作り"), and 11.13.7 (a child created under a
  // suspended parent inherits the parent's suspend count): the second half
  // resumes the suspend it answers before it builds the new instance, so a
  // child the new instance starts in its `post_restart` takes no `Suspend`
  // and no `Recreate`, and handles a normal message at once. Pekko v2.0.0's
  // `finishRecreate` resumes at `dungeon/FaultHandling.scala:283` before
  // `newActor()` and `aroundPostRestart` at `:286-288`, and takes the
  // survivors at `:280`, before both, so that child is not among them.
  let log = new_log();
  let born = Arc::new(Mutex::new(None));
  let mut system = with_catcher("Stage4bChildInPostRestart");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let failing = system.downgrade().spawn_child(
    &guardian,
    Props::new({
      let log = Arc::clone(&log);
      let born = Arc::clone(&born);
      move || StartsChildAfterRestart { log: Arc::clone(&log), born: Arc::clone(&born) }
    }),
    Some("parent"),
    SupervisorStrategy::one_for_one(3),
  );
  system.run_until_idle();
  log.lock().unwrap().clear();

  // The guardian restarts the parent, which answers its one suspend and
  // then creates `born` and sends it `ping` in its `post_restart`.
  failing.tell("boom", guardian.clone());
  system.run_until_idle();
  let seen = entries(&log);
  assert_eq!(counted(&log, "parent:post_restart"), 1, "the parent did not restart: {seen:?}");
  let born = born.lock().unwrap().clone().expect("the new instance created `born` in `post_restart`");
  assert_eq!(counted(&log, "born:post_restart"), 0, "the child of `post_restart` was recreated: {seen:?}");
  assert_eq!(counted(&log, "born:ping"), 1, "the child of `post_restart` did not take its `ping`: {seen:?}");
  assert!(
    position(&seen, "parent:post_restart") < position(&seen, "born:pre_start")
      && position(&seen, "born:pre_start") < position(&seen, "born:ping"),
    "the child did not start and then take `ping` after the parent's `post_restart`: {seen:?}"
  );
  assert_eq!(
    counts_of(&mut system, &[&failing, &born]),
    alloc::vec![Some(0), Some(0)],
    "the restart left the parent or the child of `post_restart` suspended: {seen:?}"
  );
}

// ----- children a child-terminated hook starts (design section 11.13.6)

/// Starts `x1` and `x2` in `pre_start`, stops both in `pre_restart`, and starts
/// `y` from the child-terminated hook. The hook runs once for each termination
/// notice while the restart waits; only the first notice, after which one
/// stopped child is still dying, starts `y`.
struct StartsChildFromTheHook {
  log: Log,
  children: Arc<Mutex<Vec<ActorRef>>>,
  strategy: SupervisorStrategy,
}

impl Actor for StartsChildFromTheHook {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    for name in ["x1", "x2"] {
      let x = context.actor_of(worker(name, &self.log), name).expect("the parent takes its child");
      self.children.lock().unwrap().push(x);
    }
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(String::from("parent:pre_restart"));
    let stopped = self.children.lock().unwrap().clone();
    for x in &stopped {
      context.stop(x);
    }
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(String::from("parent:post_restart"));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "simulated failure of the hooking parent");
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

#[test]
fn a_child_created_in_the_child_terminated_hook_is_restarted_with_the_survivors() {
  // Design 11.13.6, the second half's item 1 ("待つ間に作られた子は含む"),
  // 11.13.7 (a child created under a suspended parent inherits the parent's
  // suspend count), and 11.13.18 item 9.4: the parent stops `x1` and `x2` in
  // `pre_restart`, and the hook runs for each termination notice while the
  // restart waits. The first notice leaves one stopped child dying, so the
  // parent still waits in `Recreation` there, and the hook starts `y` then;
  // the second notice ends that wait and starts nothing. Pekko v2.0.0's
  // `finishRecreate` takes the survivors when the wait has ended
  // (`dungeon/FaultHandling.scala:280`), so `y` is among them and the second
  // half restarts it (`:293-294`); the `Recreate` answers the `Suspend` `y`
  // inherited, and `y` handles a normal message afterwards.
  let log = new_log();
  let children = Arc::new(Mutex::new(Vec::new()));
  let hook_runs = Arc::new(AtomicUsize::new(0));
  let notices: Arc<Mutex<Vec<ActorRef>>> = Arc::new(Mutex::new(Vec::new()));
  let created_on: Arc<Mutex<Option<usize>>> = Arc::new(Mutex::new(None));
  let mut system = with_catcher("Stage4bCreatedInHook");
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let created: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));
  let strategy = SupervisorStrategy::one_for_one(3).with_child_terminated({
    let log = Arc::clone(&log);
    let created = Arc::clone(&created);
    let hook_runs = Arc::clone(&hook_runs);
    let notices = Arc::clone(&notices);
    let created_on = Arc::clone(&created_on);
    move |context: &mut ActorContext<'_>, child: &ActorRef, _siblings: &[ActorRef]| {
      let run = hook_runs.fetch_add(1, Ordering::SeqCst) + 1;
      notices.lock().unwrap().push(child.clone());
      if run == 1 {
        let made = context.actor_of(worker("y", &log), "y").expect("the hook takes `y`");
        *created.lock().unwrap() = Some(made);
        *created_on.lock().unwrap() = Some(run);
      }
    }
  });
  let failing = system.downgrade().spawn_child(
    &guardian,
    Props::new({
      let log = Arc::clone(&log);
      let children = Arc::clone(&children);
      let strategy = strategy.clone();
      move || StartsChildFromTheHook {
        log: Arc::clone(&log),
        children: Arc::clone(&children),
        strategy: strategy.clone(),
      }
    }),
    Some("parent"),
    SupervisorStrategy::one_for_one(3),
  );
  system.run_until_idle();
  let stopped = children.lock().unwrap().clone();
  assert_eq!(stopped.len(), 2, "the parent did not start its two children");
  log.lock().unwrap().clear();

  // The parent fails, and the guardian restarts it. Its `pre_restart` stops
  // `x1` and `x2`; the hook runs once for each termination notice, and only
  // the first starts `y`.
  failing.tell("boom", guardian.clone());
  system.run_until_idle();
  let seen = entries(&log);
  assert_eq!(hook_runs.load(Ordering::SeqCst), 2, "the child-terminated hook did not run twice: {seen:?}");
  let noticed = notices.lock().unwrap().clone();
  assert_eq!(noticed.len(), 2, "the child-terminated hook did not receive both termination notices: {seen:?}");
  for child in &stopped {
    assert!(noticed.contains(child), "the hook did not receive the notice of `{}`: {seen:?}", child.path().name());
  }
  for child in &noticed {
    assert!(
      stopped.contains(child),
      "the hook received a notice of `{}`, which was not a stopped child: {seen:?}",
      child.path().name()
    );
  }
  assert_eq!(*created_on.lock().unwrap(), Some(1), "the hook did not create `y` on the first notice alone: {seen:?}");
  assert_eq!(counted(&log, "parent:post_restart"), 1, "the parent did not restart: {seen:?}");
  let y = created.lock().unwrap().clone().expect("the hook created `y`");
  assert_eq!(counted(&log, "y:pre_start"), 1, "the hook created `y` more than once: {seen:?}");
  assert_eq!(counted(&log, "y:post_restart"), 1, "the second half did not restart `y`: {seen:?}");
  assert!(
    position(&seen, "parent:post_restart") < position(&seen, "y:post_restart"),
    "`y` restarted before the parent's second half: {seen:?}"
  );
  assert_eq!(
    counts_of(&mut system, &[&failing, &y]),
    alloc::vec![Some(0), Some(0)],
    "the restart left the parent or `y` suspended: {seen:?}"
  );

  y.tell("ping", guardian.clone());
  system.run_until_idle();
  let seen = entries(&log);
  assert_eq!(counted(&log, "y:ping"), 1, "`y` did not take `ping` after its restart: {seen:?}");
  assert!(
    position(&seen, "y:post_restart") < position(&seen, "y:ping"),
    "`y` did not take `ping` after its restart: {seen:?}"
  );
}

// ----- stale Failed envelope on child-terminated hook failure (#482)

/// A parent that starts `c1`, `c2`, `c3`, and an optional `waiter` in
/// `pre_start`, keeps `c1` and `c3` across its restarts, restarts failed
/// children normally, and panics in its child-terminated hook. When `marker`
/// and `waiter` are present, `pre_restart` sends `"tick"` to `marker` and stops
/// `waiter`, pausing `run_one` after `Suspend` has been applied to children and
/// before `finish_recreate` sends `Recreate`.
struct StaleFailedHookParent {
  log: Log,
  kids: Arc<Mutex<Vec<ActorRef>>>,
  waiter: Arc<Mutex<Option<ActorRef>>>,
  marker: Option<ActorRef>,
}

impl Actor for StaleFailedHookParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    for name in ["c1", "c2", "c3"] {
      let kid = context.actor_of(worker(name, &self.log), name).expect("the parent takes its child");
      self.kids.lock().unwrap().push(kid);
    }
    if self.marker.is_some() {
      let waiter = context.actor_of(worker("waiter", &self.log), "waiter").expect("the parent takes waiter");
      *self.waiter.lock().unwrap() = Some(waiter);
    };
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(String::from("p:pre_restart"));
    if let Some(marker) = &self.marker {
      marker.tell("tick", context.self_ref());
    }
    if let Some(waiter) = self.waiter.lock().unwrap().take() {
      context.stop(&waiter);
    };
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(String::from("p:post_restart"));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(3)
      .with_child_terminated(|_context, _child, _siblings| panic!("simulated hook failure"))
  }
}

fn setup_stale_failed_fixture(
  name: &str,
  with_pause_marker: bool,
) -> (ActorSystem, ActorRef, ActorRef, ActorRef, ActorRef, ActorRef) {
  setup_stale_failed_fixture_logging(name, with_pause_marker, &new_log())
}

fn setup_stale_failed_fixture_logging(
  name: &str,
  with_pause_marker: bool,
  log: &Log,
) -> (ActorSystem, ActorRef, ActorRef, ActorRef, ActorRef, ActorRef) {
  let log = Arc::clone(log);
  let kids = Arc::new(Mutex::new(Vec::new()));
  let waiter = Arc::new(Mutex::new(None));
  let mut system = with_catcher_without_exit(name);
  let guardian = system.actor_of(parent("guardian", &log, SupervisorStrategy::default_strategy()));
  let marker = with_pause_marker.then(|| system.actor_of(worker("marker", &log)));
  let failing = system.downgrade().spawn_child(
    &guardian,
    Props::new({
      let log = Arc::clone(&log);
      let kids = Arc::clone(&kids);
      let waiter = Arc::clone(&waiter);
      move || StaleFailedHookParent {
        log: Arc::clone(&log),
        kids: Arc::clone(&kids),
        waiter: Arc::clone(&waiter),
        marker: marker.clone(),
      }
    }),
    Some("p"),
    SupervisorStrategy::default_strategy(),
  );
  system.run_until_idle();
  let (c1, c2, c3) = {
    let kids = kids.lock().unwrap();
    assert_eq!(kids.len(), 3, "the parent did not start its three children");
    (kids[0].clone(), kids[1].clone(), kids[2].clone())
  };
  // `c1` fails and is restarted by `p`, leaving `Failed(c1)` retained in `p`
  // while `p` itself is not failed (`isFailed == false`) and `c1` is running.
  c1.tell("boom", guardian.clone());
  system.run_until_idle();
  assert_eq!(
    counts_of(&mut system, &[&failing, &c1, &c3]),
    alloc::vec![Some(0), Some(0), Some(0)],
    "setup did not leave parent and surviving children unsuspended"
  );
  (system, guardian, failing, c1, c2, c3)
}

#[test]
fn issue482_child_terminated_hook_failure_skips_stale_failed_child_when_parent_is_not_failed() {
  // Pekko v2.0.0 `dungeon/FaultHandling.scala:220-225, 306, 334-339`:
  // `handleFailure` leaves `currentMessage = Envelope(Failed, c1, system)`.
  // When `p` is not failed and its `handleChildTerminated` hook fails for `c2`,
  // `handleInvokeFailure` matches the retained `Failed(c1)` envelope and skips
  // suspending `c1` while suspending other surviving children (`c3`).
  let (mut system, _guardian, _failing, c1, c2, c3) = setup_stale_failed_fixture("Issue482StaleFailedSkipsChild", true);

  system.stop(&c2);
  // Stops when `marker` handles `"tick"` sent from `p`'s `pre_restart`, after
  // `c1`/`c3` have processed any `Suspend` and before `finish_recreate` runs.
  assert!(system.run_one(), "marker did not receive `tick` from `p`'s pre_restart");

  assert_eq!(
    counts_of(&mut system, &[&c1, &c3]),
    alloc::vec![Some(0), Some(1)],
    "with a retained Failed(c1) envelope and !isFailed, `c1` must be skipped from Suspend while `c3` is suspended"
  );
}

#[test]
fn issue482_normal_message_clears_stale_failed_so_hook_failure_suspends_all_children() {
  let (mut system, guardian, failing, c1, c2, c3) =
    setup_stale_failed_fixture("Issue482NormalMsgClearsStaleFailed", true);

  // A normal message resets `currentMessage` / `failed_message`.
  failing.tell("noop", guardian);
  system.run_until_idle();

  system.stop(&c2);
  assert!(system.run_one(), "marker did not receive `tick` from `p`'s pre_restart");

  assert_eq!(
    counts_of(&mut system, &[&c1, &c3]),
    alloc::vec![Some(1), Some(1)],
    "after a normal message clears the retained Failed envelope, every surviving child must be suspended"
  );
}

#[test]
fn issue1150_recreate_on_skipped_unsuspended_child_fails_the_child_and_its_parent_restarts_it() {
  // Pekko v2.0.0 `dungeon/FaultHandling.scala:113`: when `p` keeps surviving
  // children across restart and `c1` was skipped from Suspend by the stale
  // `Failed(c1)` envelope, `finishRecreate` sends `Recreate` to unsuspended
  // `c1`. `faultRecreate` runs `preRestart` and `clearActorFields`, and its
  // `assert(mailbox.isSuspended)` fails: `systemInvoke` hands the
  // `AssertionError` to `handleInvokeFailure` (`ActorCell.scala:542-543`), so
  // `c1` suspends itself and tells `p`, with no `postRestart`. `p`'s strategy
  // restarts it, and the next `Recreate` finds `c1` suspended and its
  // instance still there (`clearActorFields` leaves `actor` set,
  // `ActorCell.scala:737-740`), so `preRestart` runs again before
  // `postRestart`.
  let log = new_log();
  let (mut system, _guardian, _failing, c1, c2, _c3) =
    setup_stale_failed_fixture_logging("Issue1150RecreateUnsuspended", false, &log);

  system.stop(&c2);
  system.run_until_idle();

  let c1_lifecycle: Vec<String> = entries(&log).into_iter().filter(|entry| entry.starts_with("c1:")).collect();
  assert_eq!(
    c1_lifecycle,
    ["c1:pre_start", "c1:pre_restart", "c1:post_restart", "c1:pre_restart", "c1:pre_restart", "c1:post_restart"],
    "the restart that reaches the unsuspended c1 must stop after pre_restart, and p's restart must run pre_restart \
     again"
  );
  assert!(!system.is_actor_terminated(&c1), "c1 must survive its failed restart");
  assert_eq!(counts_of(&mut system, &[&c1]), alloc::vec![Some(0)], "c1's second restart must answer its own suspend");
}
