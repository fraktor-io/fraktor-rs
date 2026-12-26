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

//! Replays the named runs of `../kernel/specs/interface/death_watch_debug_contract.qnt` on an actor system.

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::DebugSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{ActorLogClass, Debug, LogEvent};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_actor_ref::{TestActorRef, CALLING_THREAD_DISPATCHER_ID};
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::mem;
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum DebugDelta {
  Quiet,
  Registered,
  Removed,
}

#[derive(Deserialize)]
struct Registration {
  debug: bool,
  emitted: DebugDelta,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ParentLine {
  Started,
  NowSupervising,
  Restarting,
  Restarted,
  Stopping,
  Stopped,
}

#[derive(Deserialize)]
struct Supervision {
  debug: bool,
  emitted: Vec<ParentLine>,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  registration: Registration,
  supervision: Supervision,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  registration_changes_test: Vec<Step>,
  lifecycle_disabled_test: Vec<Step>,
  missing_logs_test: Vec<Step>,
  supervision_order_test: Vec<Step>,
  supervision_disabled_test: Vec<Step>,
  no_supervise_test: Vec<Step>,
  log_while_stopping_test: Vec<Step>,
  lifecycle_restart_and_stop_test: Vec<Step>,
  lifecycle_stop_without_child_test: Vec<Step>,
  missing_lifecycle_log_test: Vec<Step>,
}

#[derive(Debug, Eq, PartialEq)]
struct Record {
  message: String,
  class: Option<ActorLogClass>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: Vec<Record>,
  actual: Vec<Record>,
}

struct Watchee;

impl Actor for Watchee {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn lifecycle_system(debug: bool) -> ActorSystem {
  let settings = DebugSettings::defaults().with_lifecycle(debug);
  let dispatchers = Dispatchers::new(vec![DispatcherConfig {
    id: CALLING_THREAD_DISPATCHER_ID.to_owned(),
    kind: DispatcherKind::CallingThread,
  }]);
  let setup = ActorSystemSetup::empty().and(settings).and(dispatchers);
  ActorSystem::with_setup("deathWatchDebug", Arc::new(ChannelBoundary::new()), setup)
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  let mut system = lifecycle_system(steps[0].registration.debug);
  let watcher = TestActorRef::new(&mut system, || Watchee);
  let watchee = system.actor_of(Props::new(|| Watchee));
  let source = watchee.path().to_string();
  let seen = Arc::new(Mutex::new(Vec::new()));
  let receiver = system.function_ref("captureWatchLogs", {
    let seen = Arc::clone(&seen);
    move |_: Option<&ActorRef>, message: Message| {
      if let Some(event) = message.downcast_ref::<Debug>() {
        if event.log_source() == source
          && (event.message().is_some_and(|text| text.starts_with("now watched by"))
            || event.message().is_some_and(|text| text.starts_with("no longer watched by")))
        {
          seen.lock().unwrap().push(Record {
            message: event.message().expect("the event carries a message").to_owned(),
            class: event.actor_log_class(),
          });
        }
      }
    }
  });
  assert!(system.event_stream().subscribe(Some(receiver), EventClass::of::<Debug>()));
  for step in steps {
    match step.action.as_str() {
      | "initEnabled" | "initDisabled" | "initMissingLogs" => {},
      | "addWatch" => {
        watcher.watch(&watchee);
      },
      | "removeWatch" => {
        watcher.unwatch(&watchee);
      },
      | action => panic!("unrecognized DeathWatch action {action}"),
    }
    system.run_until_idle();
    let line = match step.registration.emitted {
      | DebugDelta::Quiet => None,
      | DebugDelta::Registered => Some(format!("now watched by {}", watcher.actor_ref())),
      | DebugDelta::Removed => Some(format!("no longer watched by {}", watcher.actor_ref())),
    };
    let model: Vec<_> =
      line.into_iter().map(|message| Record { message, class: Some(ActorLogClass::of::<Watchee>()) }).collect();
    let actual = mem::take(&mut *seen.lock().unwrap());
    if actual != model {
      return Err(Difference { action: step.action.clone(), model, actual });
    }
  }
  Ok(())
}

/// Starts a child in `pre_start`, on `"spawn"`, and on `"stopThenSpawn"`
/// after asking itself to stop.
struct Spawner {
  spawned: Arc<Mutex<usize>>,
}

impl Spawner {
  fn spawn(&self, context: &mut ActorContext<'_>) {
    let mut spawned = self.spawned.lock().unwrap();
    context.actor_of(Props::new(|| Watchee), &format!("child{spawned}")).expect("the parent starts its child");
    *spawned += 1;
  }
}

impl Actor for Spawner {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.spawn(context);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&str>().copied() {
      | Some("spawn") => self.spawn(context),
      | Some("fail") => panic!("restart parent"),
      | Some("stopThenSpawn") => {
        let own = context.self_ref();
        context.stop(&own);
        self.spawn(context);
      },
      | _ => {},
    };
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    Ok(())
  }
}

fn parent_line(message: &str) -> Option<ParentLine> {
  if message.starts_with("started (") {
    Some(ParentLine::Started)
  } else if message.starts_with("now supervising ") {
    Some(ParentLine::NowSupervising)
  } else if message == "restarting" {
    Some(ParentLine::Restarting)
  } else if message == "restarted" {
    Some(ParentLine::Restarted)
  } else if message == "stopping" {
    Some(ParentLine::Stopping)
  } else if message == "stopped" {
    Some(ParentLine::Stopped)
  } else {
    None
  }
}

#[derive(Debug)]
struct SupervisionDifference {
  action: String,
  model: Vec<ParentLine>,
  actual: Vec<ParentLine>,
}

fn replay_supervision(steps: &[Step]) -> Result<(), SupervisionDifference> {
  let mut system = lifecycle_system(steps[0].supervision.debug);
  let seen = Arc::new(Mutex::new(Vec::new()));
  let source = Arc::new(Mutex::new(String::new()));
  let receiver = system.function_ref("captureParentLogs", {
    let seen = Arc::clone(&seen);
    let source = Arc::clone(&source);
    move |_: Option<&ActorRef>, message: Message| {
      if let Some(event) = message.downcast_ref::<Debug>() {
        if event.log_source() == *source.lock().unwrap() {
          seen.lock().unwrap().extend(parent_line(event.message().expect("the event carries a message")));
        }
      }
    }
  });
  assert!(system.event_stream().subscribe(Some(receiver), EventClass::of::<Debug>()));
  let spawned = Arc::new(Mutex::new(0));
  let mut parent = None;
  let mut expected_spawns = 0usize;
  for step in steps {
    match step.action.as_str() {
      | "initSupervision"
      | "initSupervisionDisabled"
      | "initNoSupervise"
      | "initLogWhileStopping"
      | "initMissingLifecycleLog" => {},
      | "startParentWithChild" => {
        let props = Props::new({
          let spawned = Arc::clone(&spawned);
          move || Spawner { spawned: Arc::clone(&spawned) }
        });
        let started = system.actor_of_named(props, "parent").unwrap();
        *source.lock().unwrap() = started.path().to_string();
        parent = Some(started);
        expected_spawns += 1;
      },
      | "spawnFromMessage" => {
        parent.as_ref().unwrap().tell("spawn", system.dead_letters());
        expected_spawns += 1;
      },
      | "stopThenSpawn" => {
        parent.as_ref().unwrap().tell("stopThenSpawn", system.dead_letters());
        expected_spawns += 1;
      },
      | "restartParent" => parent.as_ref().unwrap().tell("fail", system.dead_letters()),
      | "finishStopParent" => system.stop(parent.as_ref().unwrap()),
      | action => panic!("unrecognized supervision action {action}"),
    }
    system.run_until_idle();
    let actual = mem::take(&mut *seen.lock().unwrap());
    if actual != step.supervision.emitted {
      return Err(SupervisionDifference {
        action: step.action.clone(),
        model: step.supervision.emitted.clone(),
        actual,
      });
    }
  }
  assert_eq!(*spawned.lock().unwrap(), expected_spawns, "every spawn step starts one child");
  Ok(())
}

#[test]
fn death_watch_debug_replays_the_parent_supervise_turn() {
  let traces: Traces = itf::from_str(include_str!("death_watch_debug_traces.json")).unwrap();
  for trace in [
    traces.supervision_order_test,
    traces.supervision_disabled_test,
    traces.lifecycle_restart_and_stop_test,
    traces.lifecycle_stop_without_child_test,
  ] {
    assert!(!trace.is_empty());
    replay_supervision(&trace).unwrap();
  }
}

#[test]
fn death_watch_debug_rejects_a_parent_without_its_supervise_turn() {
  let traces: Traces = itf::from_str(include_str!("death_watch_debug_no_supervise_traces.json")).unwrap();
  let difference = replay_supervision(&traces.no_supervise_test).unwrap_err();
  assert_eq!(difference.action, "startParentWithChild");
  assert_eq!(difference.model, vec![ParentLine::Started]);
  assert_eq!(difference.actual, vec![ParentLine::Started, ParentLine::NowSupervising]);
}

#[test]
fn death_watch_debug_rejects_a_stopping_parent_that_logs_its_child() {
  let traces: Traces = itf::from_str(include_str!("death_watch_debug_log_while_stopping_traces.json")).unwrap();
  let difference = replay_supervision(&traces.log_while_stopping_test).unwrap_err();
  assert_eq!(difference.action, "stopThenSpawn");
  assert_eq!(difference.model, vec![ParentLine::Stopping, ParentLine::Stopped, ParentLine::NowSupervising]);
  assert_eq!(difference.actual, vec![ParentLine::Stopping, ParentLine::Stopped]);
}

#[test]
fn death_watch_debug_rejects_missing_lifecycle_logs() {
  let traces: Traces = itf::from_str(include_str!("death_watch_debug_missing_lifecycle_log_traces.json")).unwrap();
  let difference = replay_supervision(&traces.missing_lifecycle_log_test).unwrap_err();
  assert_eq!(difference.action, "startParentWithChild");
  assert_eq!(difference.model, vec![ParentLine::NowSupervising]);
  assert_eq!(difference.actual, vec![ParentLine::Started, ParentLine::NowSupervising]);
}

#[test]
fn death_watch_debug_replays_watch_changes_and_disabled_logging() {
  let traces: Traces = itf::from_str(include_str!("death_watch_debug_traces.json")).unwrap();
  for trace in [traces.registration_changes_test, traces.lifecycle_disabled_test] {
    assert!(!trace.is_empty());
    replay(&trace).unwrap();
  }
}

#[test]
fn death_watch_debug_rejects_missing_watch_logs() {
  let traces: Traces = itf::from_str(include_str!("death_watch_debug_missing_logs_traces.json")).unwrap();
  let difference = replay(&traces.missing_logs_test).unwrap_err();
  assert_eq!(difference.action, "addWatch");
  assert!(difference.model.is_empty());
  assert_eq!(difference.actual.len(), 1);
  assert!(difference.actual[0].message.starts_with("now watched by TestActor["));
  assert_eq!(difference.actual[0].class, Some(ActorLogClass::of::<Watchee>()));
}
