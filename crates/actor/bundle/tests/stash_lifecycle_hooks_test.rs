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

//! Regression tests for #2569: `pre_restart` and `post_stop_with_context`
//! decide about the stash and keep the failed message as current for `stash()`,
//! matching Apache Pekko v2.0.0 (`Stash.scala:88-101,181-189`,
//! `ActorCell.scala:578,737-740`, `FaultHandling.scala:99-110,247-276`).
//!
//! A delivery keeps one copy of its message for both readers of Pekko's
//! `currentMessage`, the stash and `pre_restart` (#2378), so the tests also put
//! a message aside in the delivery that fails.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dead_letter::DeadLetter,
    logging::{Error, LogEvent},
    setup::ActorSystemSetup,
    supervision::{ActorError, FailureCause, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  event::EventClass,
  message::Message,
};

#[derive(Clone, Copy)]
enum HookMode {
  PreRestartDefault,
  PreRestartDropsStash,
  PreRestartStashesFailedThenUnstashes,
  PreRestartDoubleStashFails,
  ReceiveStashesThenFails,
  ReceiveStashesTwice,
  PostStopStashesFailedThenUnstashes,
  PostStopDropsStash,
}

/// What the actors of a scenario tell the test.
#[derive(Clone, Default)]
struct Notes {
  received: Arc<Mutex<Vec<String>>>,
  /// The message that `pre_restart` was given.
  failed: Arc<Mutex<Vec<String>>>,
}

struct StashHookActor {
  mode: HookMode,
  restarted: Arc<AtomicBool>,
  notes: Notes,
}

impl Actor for StashHookActor {
  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.restarted.store(true, Ordering::SeqCst);
    let failed = message.and_then(Message::downcast_ref::<&str>).copied().unwrap_or("nothing");
    self.notes.failed.lock().unwrap().push(failed.to_owned());
    match self.mode {
      | HookMode::PreRestartDefault | HookMode::ReceiveStashesThenFails | HookMode::ReceiveStashesTwice => {
        context.unstash_all();
        Ok(())
      },
      | HookMode::PreRestartDropsStash => Ok(()),
      | HookMode::PreRestartStashesFailedThenUnstashes => {
        context.stash()?;
        context.unstash_all();
        Ok(())
      },
      | HookMode::PreRestartDoubleStashFails => {
        context.stash()?;
        context.unstash_all();
        Ok(())
      },
      | HookMode::PostStopStashesFailedThenUnstashes | HookMode::PostStopDropsStash => Ok(()),
    }
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    match self.mode {
      | HookMode::PostStopStashesFailedThenUnstashes => {
        context.stash()?;
        context.unstash_all();
        Ok(())
      },
      | HookMode::PostStopDropsStash => Ok(()),
      | _ => {
        context.unstash_all();
        Ok(())
      },
    }
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(text) = message.downcast_ref::<&str>() else {
      return Ok(());
    };
    if self.restarted.load(Ordering::SeqCst) {
      self.notes.received.lock().unwrap().push((*text).to_owned());
      return Ok(());
    }
    match *text {
      | "aside" => context.stash()?,
      | "fail" => {
        match self.mode {
          | HookMode::PreRestartDoubleStashFails | HookMode::ReceiveStashesThenFails => context.stash()?,
          | HookMode::ReceiveStashesTwice => {
            context.stash()?;
            context.stash()?;
          },
          | _ => {},
        }
        return Err(ActorError::message("boom"));
      },
      | other => self.notes.received.lock().unwrap().push(other.to_owned()),
    }
    Ok(())
  }
}

struct HookParent {
  mode: HookMode,
  stop_on_failure: bool,
  restarted: Arc<AtomicBool>,
  notes: Notes,
  child_slot: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for HookParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let mode = self.mode;
    let restarted = Arc::clone(&self.restarted);
    let notes = self.notes.clone();
    let child = context
      .actor_of(
        Props::new(move || StashHookActor { mode, restarted: Arc::clone(&restarted), notes: notes.clone() }),
        "child",
      )
      .unwrap();
    *self.child_slot.lock().unwrap() = Some(child);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    if self.stop_on_failure {
      SupervisorStrategy::stopping_strategy()
    } else {
      SupervisorStrategy::one_for_one(10)
    }
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// What a scenario left behind.
struct Outcome {
  received: Vec<String>,
  failed: Vec<String>,
  dead: Vec<String>,
  errors: Vec<String>,
}

fn run_scenario(mode: HookMode, stop_on_failure: bool) -> Outcome {
  let mut system = ActorSystem::with_setup_and_failure_catcher(
    "StashHooks",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty(),
    Arc::new(UnwindCatcher),
  );
  let dead: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
  let dead_sink = Arc::clone(&dead);
  let dl_listener = system.function_ref("dl", move |_, message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      if let Some(text) = letter.message().downcast_ref::<&str>() {
        dead_sink.lock().unwrap().push((*text).to_owned());
      }
    }
  });
  system.event_stream().subscribe(Some(dl_listener), EventClass::of::<DeadLetter>());

  let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
  let err_sink = Arc::clone(&errors);
  let err_listener = system.function_ref("err", move |_, message| {
    if let Some(err) = message.downcast_ref::<Error>() {
      if let Some(text) = err.message() {
        err_sink.lock().unwrap().push(text.to_owned());
      }
    }
  });
  system.event_stream().subscribe(Some(err_listener), EventClass::of::<Error>());

  let restarted = Arc::new(AtomicBool::new(false));
  let notes = Notes::default();
  let child_slot = Arc::new(Mutex::new(None));
  let slot_for_parent = Arc::clone(&child_slot);
  let notes_for_parent = notes.clone();
  let _parent = system.actor_of(Props::new(move || HookParent {
    mode,
    stop_on_failure,
    restarted: Arc::clone(&restarted),
    notes: notes_for_parent.clone(),
    child_slot: Arc::clone(&slot_for_parent),
  }));
  system.run_until_idle();

  let child = child_slot.lock().unwrap().clone().expect("child must start");
  child.tell("aside", system.dead_letters());
  child.tell("fail", system.dead_letters());
  child.tell("next", system.dead_letters());
  system.run_until_idle();

  let read = |notes: &Mutex<Vec<String>>| notes.lock().unwrap().clone();
  Outcome { received: read(&notes.received), failed: read(&notes.failed), dead: read(&dead), errors: read(&errors) }
}

const DOUBLE_STASH: &str = "Can't stash the same message more than once";

#[test]
fn pre_restart_default_unstashes_for_new_instance() {
  let outcome = run_scenario(HookMode::PreRestartDefault, false);
  assert_eq!(outcome.received, ["aside", "next"]);
}

#[test]
fn pre_restart_without_unstash_discards_stash() {
  let outcome = run_scenario(HookMode::PreRestartDropsStash, false);
  assert_eq!(outcome.received, ["next"]);
}

#[test]
fn pre_restart_stashes_failed_message_and_unstashes() {
  let outcome = run_scenario(HookMode::PreRestartStashesFailedThenUnstashes, false);
  assert_eq!(outcome.received, ["aside", "fail", "next"]);
}

/// `Stash.scala:182` and `FaultHandling.scala:101` read the same
/// `currentMessage`, so a message that was put aside before the failure is both
/// in the stash and what `pre_restart` gets.
#[test]
fn a_message_stashed_before_the_failure_reaches_pre_restart_and_stays_in_the_stash() {
  let outcome = run_scenario(HookMode::ReceiveStashesThenFails, false);
  assert_eq!(outcome.failed, ["fail"]);
  assert_eq!(outcome.received, ["aside", "fail", "next"]);
  assert_eq!(outcome.dead, Vec::<String>::new());
}

/// `Stash.scala:183-186`: the second `stash` of one delivery throws. The first
/// one took effect, and "aside", which an earlier delivery put aside, did not
/// count against it.
#[test]
fn stashing_a_message_twice_in_one_delivery_fails_the_delivery() {
  let outcome = run_scenario(HookMode::ReceiveStashesTwice, false);
  assert!(outcome.errors.iter().any(|text| text.contains(DOUBLE_STASH)), "errors: {:?}", outcome.errors);
  assert_eq!(outcome.failed, ["fail"]);
  assert_eq!(outcome.received, ["aside", "fail", "next"]);
}

#[test]
fn pre_restart_double_stash_of_failed_message_fails_the_hook() {
  let outcome = run_scenario(HookMode::PreRestartDoubleStashFails, false);
  assert!(
    outcome.errors.iter().any(|text| text.contains(DOUBLE_STASH)),
    "expected the double-stash error of pre_restart, got errors: {:?}",
    outcome.errors
  );
}

#[test]
fn post_stop_stashes_failed_message_and_unstashes_to_dead_letters() {
  let outcome = run_scenario(HookMode::PostStopStashesFailedThenUnstashes, true);
  assert_eq!(outcome.dead, ["aside", "fail", "next"]);
}

#[test]
fn post_stop_without_unstash_discards_stash() {
  let outcome = run_scenario(HookMode::PostStopDropsStash, true);
  assert_eq!(outcome.dead, ["next"]);
}
