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
  PreRestartDoubleStashPanics,
  PostStopStashesFailedThenUnstashes,
  PostStopDropsStash,
}

struct StashHookActor {
  mode: HookMode,
  restarted: Arc<AtomicBool>,
  received: Arc<Mutex<Vec<String>>>,
}

impl Actor for StashHookActor {
  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.restarted.store(true, Ordering::SeqCst);
    match self.mode {
      | HookMode::PreRestartDefault => {
        context.unstash_all();
        Ok(())
      },
      | HookMode::PreRestartDropsStash => Ok(()),
      | HookMode::PreRestartStashesFailedThenUnstashes => {
        context.stash();
        context.unstash_all();
        Ok(())
      },
      | HookMode::PreRestartDoubleStashPanics => {
        context.stash();
        context.unstash_all();
        Ok(())
      },
      | HookMode::PostStopStashesFailedThenUnstashes | HookMode::PostStopDropsStash => Ok(()),
    }
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    match self.mode {
      | HookMode::PostStopStashesFailedThenUnstashes => {
        context.stash();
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
      self.received.lock().unwrap().push((*text).to_owned());
      return Ok(());
    }
    match *text {
      | "aside" => context.stash(),
      | "fail" => {
        if matches!(self.mode, HookMode::PreRestartDoubleStashPanics) {
          context.stash();
        }
        return Err(ActorError::message("boom"));
      },
      | other => self.received.lock().unwrap().push(other.to_owned()),
    }
    Ok(())
  }
}

struct HookParent {
  mode: HookMode,
  stop_on_failure: bool,
  restarted: Arc<AtomicBool>,
  received: Arc<Mutex<Vec<String>>>,
  child_slot: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for HookParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let mode = self.mode;
    let restarted = Arc::clone(&self.restarted);
    let received = Arc::clone(&self.received);
    let child = context
      .actor_of(
        Props::new(move || StashHookActor {
          mode,
          restarted: Arc::clone(&restarted),
          received: Arc::clone(&received),
        }),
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

fn run_scenario(mode: HookMode, stop_on_failure: bool) -> (Vec<String>, Vec<String>, Vec<String>) {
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
  let received = Arc::new(Mutex::new(Vec::new()));
  let child_slot = Arc::new(Mutex::new(None));
  let slot_for_parent = Arc::clone(&child_slot);
  let received_for_parent = Arc::clone(&received);
  let _parent = system.actor_of(Props::new(move || HookParent {
    mode,
    stop_on_failure,
    restarted: Arc::clone(&restarted),
    received: Arc::clone(&received_for_parent),
    child_slot: Arc::clone(&slot_for_parent),
  }));
  system.run_until_idle();

  let child = child_slot.lock().unwrap().clone().expect("child must start");
  child.tell("aside", system.dead_letters());
  child.tell("fail", system.dead_letters());
  child.tell("next", system.dead_letters());
  system.run_until_idle();

  let got_received = received.lock().unwrap().clone();
  let got_dead = dead.lock().unwrap().clone();
  let got_errors = errors.lock().unwrap().clone();
  (got_received, got_dead, got_errors)
}

#[test]
fn pre_restart_default_unstashes_for_new_instance() {
  let (received, _, _) = run_scenario(HookMode::PreRestartDefault, false);
  assert_eq!(received, vec!["aside", "next"]);
}

#[test]
fn pre_restart_without_unstash_discards_stash() {
  let (received, _, _) = run_scenario(HookMode::PreRestartDropsStash, false);
  assert_eq!(received, vec!["next"]);
}

#[test]
fn pre_restart_stashes_failed_message_and_unstashes() {
  let (received, _, _) = run_scenario(HookMode::PreRestartStashesFailedThenUnstashes, false);
  assert_eq!(received, vec!["aside", "fail", "next"]);
}

#[test]
fn pre_restart_double_stash_of_failed_message_panics() {
  let (_, _, errors) = run_scenario(HookMode::PreRestartDoubleStashPanics, false);
  assert!(
    errors.iter().any(|msg| msg.contains("Can't stash the same message more than once")),
    "expected double-stash panic in pre_restart, got errors: {errors:?}"
  );
}

#[test]
fn post_stop_stashes_failed_message_and_unstashes_to_dead_letters() {
  let (_, dead, _) = run_scenario(HookMode::PostStopStashesFailedThenUnstashes, true);
  assert_eq!(dead, vec!["aside", "fail", "next"]);
}

#[test]
fn post_stop_without_unstash_discards_stash() {
  let (_, dead, _) = run_scenario(HookMode::PostStopDropsStash, true);
  assert_eq!(dead, vec!["next"]);
}
