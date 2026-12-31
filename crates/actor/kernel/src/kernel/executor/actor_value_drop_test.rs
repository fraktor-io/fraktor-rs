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

//! How long the recipe of an actor lives (#2480): a cell keeps it for a restart, whatever its
//! hooks do.

use std::panic::{catch_unwind, AssertUnwindSafe};

use super::fatal_end_test::{executor_with as executor_without_catcher, CALLING_THREAD};
use super::*;
use crate::kernel::actor::supervision::FailureCause;

/// The code of the user that runs on what its cell has lent out.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Hook {
  PreStart,
  ChildTerminated,
  PreRestart,
  Recipe,
  PostRestart,
}

/// Panics once, in the hook that the test names.
#[derive(Clone, Default)]
struct Trap(Arc<Mutex<Option<Hook>>>);

impl Trap {
  fn set(&self, hook: Hook) {
    *self.0.lock().unwrap() = Some(hook);
  }

  fn spring(&self, hook: Hook) {
    let is_set = self.0.lock().unwrap().take_if(|set| *set == hook).is_some();
    assert!(!is_set, "{hook:?} panics (expected)");
  }
}

/// Counts the messages it takes, and keeps its children over a restart.
struct Fragile {
  trap: Trap,
  taken: Arc<AtomicUsize>,
}

impl Actor for Fragile {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let trap = self.trap.clone();
    SupervisorStrategy::default_strategy().with_child_terminated(move |_, _, _| trap.spring(Hook::ChildTerminated))
  }

  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.trap.spring(Hook::PreStart);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.taken.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.trap.spring(Hook::PreRestart);
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.trap.spring(Hook::PostRestart);
    Ok(())
  }
}

/// Restarts `actor` as its supervisor does, on the thread of the caller.
fn restart(executor: &Executor, actor: &ActorRef) {
  if !executor.mailbox_of(actor).unwrap().is_suspended() {
    executor.send_system(actor, SystemMessage::Suspend);
  }
  executor.send_system(actor, SystemMessage::Recreate { cause: RestartCause::new(ActorError::message("restart")) });
}

/// Returns how many messages the actor takes that is restarted after `hook` has panicked. The
/// panic goes to the caller, on whose thread the actor runs, and the system stays open (#2658).
fn messages_taken_after_a_panic_in(hook: Hook) -> usize {
  let strategy = SupervisorStrategy::default_strategy();
  let executor = executor_without_catcher("PanickedHook", None, Arc::new(StdLockFactory), strategy);
  let (trap, taken) = (Trap::default(), Arc::new(AtomicUsize::new(0)));
  let (set, count) = (trap.clone(), Arc::clone(&taken));
  let recipe = Props::new(move || {
    set.spring(Hook::Recipe);
    Fragile { trap: set.clone(), taken: Arc::clone(&count) }
  });
  let on_callers_thread = |props: Props| props.with_dispatcher(CALLING_THREAD);

  if hook == Hook::PreStart {
    trap.set(hook);
  }
  let start = || executor.try_spawn_user(on_callers_thread(recipe), Some("fragile")).map(drop);
  let started = catch_unwind(AssertUnwindSafe(start));
  let actor = executor.user_guardian().child_by_name("fragile").expect("the parent holds the actor");
  let panicked = match hook {
    | Hook::PreStart => started.is_err(),
    | Hook::ChildTerminated => {
      let child = executor.spawn_named_child(&actor, on_callers_thread(Props::empty()), "child").unwrap();
      trap.set(hook);
      catch_unwind(AssertUnwindSafe(|| executor.stop(&child))).is_err()
    },
    | Hook::PreRestart | Hook::Recipe | Hook::PostRestart => {
      trap.set(hook);
      catch_unwind(AssertUnwindSafe(|| restart(&executor, &actor))).is_err()
    },
  };
  assert!(panicked, "{hook:?} panics on the thread of the caller");
  assert!(!executor.is_terminated(), "a panic in {hook:?} leaves the system open");

  restart(&executor, &actor);
  actor.tell("message", actor.no_sender());
  taken.load(Ordering::SeqCst)
}

#[test]
fn a_restart_after_a_panicked_hook_still_builds_the_actor_from_its_recipe() {
  let hooks = [Hook::PreStart, Hook::ChildTerminated, Hook::PreRestart, Hook::Recipe, Hook::PostRestart];
  let taken = hooks.map(|hook| (hook, messages_taken_after_a_panic_in(hook)));
  assert_eq!(taken, hooks.map(|hook| (hook, 1)), "the actor of the recipe takes the message");
}
