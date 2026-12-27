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

use core::any::Any;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::DebugSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Debug, EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, Setup};
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::ActorIdentity;
use fraktor_actor_kernel::kernel::actor::Identify;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_testkit::test_kit::TestProbe;
const ACTOR_LOG_CLASS: i32 = 3;

#[derive(Clone, Debug, Eq, PartialEq)]
struct CapturedDebug {
  source: String,
  class: i32,
  message: String,
}

type CapturedLog = Arc<Mutex<Vec<CapturedDebug>>>;

struct DebugCollectorActor {
  events: Arc<Mutex<Vec<CapturedDebug>>>,
}

impl Actor for DebugCollectorActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      assert_eq!(debug.level(), LogLevel::Debug);
      self.events.lock().unwrap().push(CapturedDebug {
        source: debug.log_source().to_string(),
        class: debug.log_class(),
        message: debug.message().expect("the event carries a message").to_string(),
      });
    };
    Ok(())
  }
}

struct RecordingDebugSink {
  events: Arc<Mutex<Vec<CapturedDebug>>>,
}

impl EventSink for RecordingDebugSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Debug {
      self.events.lock().unwrap().push(CapturedDebug {
        source: event.log_source().to_string(),
        class: event.log_class(),
        message: event.message().expect("the event carries a message").to_string(),
      });
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

struct LeafActor;

impl Actor for LeafActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct ParentActor {
  stop_parent_on_child_post_stop: bool,
  child_stop_observation: Option<ChildStopObservation>,
  child_slot: Arc<Mutex<Option<ActorRef>>>,
}

#[derive(Clone)]
struct ChildStopObservation {
  sink_events: CapturedLog,
  at_child_stop: CapturedLog,
}

impl Actor for ParentActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let parent_ref = context.self_ref();
    let stop_parent = self.stop_parent_on_child_post_stop;
    let observation = self.child_stop_observation.clone();
    let child = context
      .actor_of(
        Props::new(move || StopParentOnPostStopChild {
          parent: parent_ref.clone(),
          stop_parent,
          observation: observation.clone(),
        }),
        "child",
      )
      .unwrap();
    *self.child_slot.lock().unwrap() = Some(child);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&str>() != Some(&"boom"), "boom");
    Ok(())
  }
}

struct StopParentOnPostStopChild {
  parent: ActorRef,
  stop_parent: bool,
  observation: Option<ChildStopObservation>,
}

impl Actor for StopParentOnPostStopChild {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(observation) = &self.observation {
      *observation.at_child_stop.lock().unwrap() = observation.sink_events.lock().unwrap().clone();
    }
    if self.stop_parent {
      context.stop(&self.parent);
    };
    Ok(())
  }
}

struct RestartingGrandparent {
  parent_slot: Arc<Mutex<Option<ActorRef>>>,
  child_slot: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for RestartingGrandparent {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::default_strategy()
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child_slot = Arc::clone(&self.child_slot);
    let parent = context
      .actor_of(
        Props::new(move || ParentActor {
          stop_parent_on_child_post_stop: true,
          child_stop_observation: None,
          child_slot: Arc::clone(&child_slot),
        }),
        "parent",
      )
      .unwrap();
    *self.parent_slot.lock().unwrap() = Some(parent);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Owns a function reference, and optionally a child whose `post_stop` sends
/// the owner a second `Terminate` before its exit reaches the owner.
struct FunctionRefOwner {
  with_child: bool,
  function_slot: Arc<Mutex<Option<ActorRef>>>,
  handler_calls: Arc<Mutex<usize>>,
}

impl Actor for FunctionRefOwner {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let handler_calls = Arc::clone(&self.handler_calls);
    let function_ref = context.add_function_ref(move |_: Option<&ActorRef>, _: Message| {
      *handler_calls.lock().unwrap() += 1;
    });
    *self.function_slot.lock().unwrap() = Some(function_ref.as_actor_ref());
    if self.with_child {
      let parent = context.self_ref();
      context
        .actor_of(
          Props::new(move || StopParentOnPostStopChild {
            parent: parent.clone(),
            stop_parent: true,
            observation: None,
          }),
          "child",
        )
        .unwrap();
    };
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Watches `target` from `pre_start` and records every `Terminated` it gets.
struct TerminatedRecorder {
  target: ActorRef,
  seen: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for TerminatedRecorder {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.target)?;
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.seen.lock().unwrap().push(terminated.target().clone());
    };
    Ok(())
  }
}

fn setup_with_debug(settings: DebugSettings) -> ActorSystemSetup {
  ActorSystemSetup::from_setups([Arc::new(settings) as Arc<dyn Setup>])
}

fn new_system(name: &str, setup: Option<ActorSystemSetup>) -> ActorSystem {
  let boundary = Arc::new(ChannelBoundary::new());
  match setup {
    | Some(setup) => ActorSystem::with_setup(name, boundary, setup),
    | None => ActorSystem::new(name, boundary),
  }
}

fn attach_debug_observers(system: &mut ActorSystem) -> (CapturedLog, CapturedLog) {
  let stream_events = Arc::new(Mutex::new(Vec::new()));
  let sink_events = Arc::new(Mutex::new(Vec::new()));
  let collector_events = Arc::clone(&stream_events);
  let collector = system
    .actor_of_named(Props::new(move || DebugCollectorActor { events: Arc::clone(&collector_events) }), "collector")
    .unwrap();
  assert!(system.event_stream().subscribe(Some(collector), EventClass::of::<Debug>()));
  system.set_event_sink(Arc::new(RecordingDebugSink { events: Arc::clone(&sink_events) }));
  system.run_until_idle();
  (stream_events, sink_events)
}

#[test]
fn parent_with_child_publishes_stopping_debug_once_when_debug_lifecycle_enabled() {
  let settings = DebugSettings::defaults().with_lifecycle(true);
  assert!(settings.lifecycle());
  assert_eq!(DebugSettings::default(), DebugSettings::defaults());
  assert!(!DebugSettings::defaults().lifecycle());

  let mut system = new_system("StoppingDebugEnabled", Some(setup_with_debug(settings)));
  let (stream_events, sink_events) = attach_debug_observers(&mut system);
  let child_slot = Arc::new(Mutex::new(None));
  let parent = system
    .actor_of_named(
      Props::new({
        let child_slot = Arc::clone(&child_slot);
        move || ParentActor {
          stop_parent_on_child_post_stop: false,
          child_stop_observation: None,
          child_slot: Arc::clone(&child_slot),
        }
      }),
      "parent",
    )
    .unwrap();
  system.run_until_idle();
  assert!(child_slot.lock().unwrap().is_some());

  system.stop(&parent);
  system.run_until_idle();

  let expected =
    CapturedDebug { source: parent.path().to_string(), class: ACTOR_LOG_CLASS, message: "stopping".to_string() };
  let stream_stopping: Vec<_> =
    stream_events.lock().unwrap().iter().filter(|event| event.message == "stopping").cloned().collect();
  let sink_stopping: Vec<_> =
    sink_events.lock().unwrap().iter().filter(|event| event.message == "stopping").cloned().collect();
  assert_eq!(stream_stopping, vec![expected.clone()]);
  assert_eq!(sink_stopping, vec![expected]);
}

#[test]
fn stopping_debug_precedes_child_exit_and_is_not_repeated_during_termination() {
  let settings = DebugSettings::defaults().with_lifecycle(true);
  let mut system = new_system("StoppingDebugDedup", Some(setup_with_debug(settings)));
  let (stream_events, sink_events) = attach_debug_observers(&mut system);
  let at_child_stop = Arc::new(Mutex::new(Vec::new()));
  let observation =
    ChildStopObservation { sink_events: Arc::clone(&sink_events), at_child_stop: Arc::clone(&at_child_stop) };
  let child_slot = Arc::new(Mutex::new(None));
  let parent = system
    .actor_of_named(
      Props::new(move || ParentActor {
        stop_parent_on_child_post_stop: true,
        child_stop_observation: Some(observation.clone()),
        child_slot: Arc::clone(&child_slot),
      }),
      "parent",
    )
    .unwrap();
  system.run_until_idle();

  assert!(sink_events.lock().unwrap().iter().all(|event| event.message != "stopping"));
  // The child's post_stop records the sink and sends another Terminate to
  // the parent before the child's DeathWatchNotification is enqueued.
  system.stop(&parent);
  system.run_until_idle();

  let expected =
    CapturedDebug { source: parent.path().to_string(), class: ACTOR_LOG_CLASS, message: "stopping".to_string() };
  let stopping_at_child_stop: Vec<_> =
    at_child_stop.lock().unwrap().iter().filter(|event| event.message == "stopping").cloned().collect();
  let stream_stopping: Vec<_> =
    stream_events.lock().unwrap().iter().filter(|event| event.message == "stopping").cloned().collect();
  let sink_stopping: Vec<_> =
    sink_events.lock().unwrap().iter().filter(|event| event.message == "stopping").cloned().collect();
  assert_eq!(stopping_at_child_stop, vec![expected.clone()]);
  assert_eq!(stream_stopping, vec![expected.clone()]);
  assert_eq!(sink_stopping, vec![expected]);
  system.actor_of_named(Props::new(|| LeafActor), "parent").expect("the child exit allowed the parent to finish");
}

#[test]
fn childless_actor_immediate_stop_does_not_publish_stopping_debug() {
  let settings = DebugSettings::defaults().with_lifecycle(true);
  let mut system = new_system("StoppingDebugChildless", Some(setup_with_debug(settings)));
  let (stream_events, sink_events) = attach_debug_observers(&mut system);
  let leaf = system.actor_of_named(Props::new(|| LeafActor), "leaf").unwrap();
  system.run_until_idle();

  system.stop(&leaf);
  system.run_until_idle();

  assert!(stream_events.lock().unwrap().iter().all(|event| event.message != "stopping"));
  assert!(sink_events.lock().unwrap().iter().all(|event| event.message != "stopping"));
}

#[test]
fn default_system_and_defaults_debug_settings_do_not_publish_stopping_debug() {
  for (name, setup) in [
    ("StoppingDebugDefaultSystem", None),
    ("StoppingDebugDefaultSettings", Some(setup_with_debug(DebugSettings::defaults()))),
  ] {
    let mut system = new_system(name, setup);
    let (stream_events, sink_events) = attach_debug_observers(&mut system);
    let child_slot = Arc::new(Mutex::new(None));
    let parent = system
      .actor_of_named(
        Props::new({
          let child_slot = Arc::clone(&child_slot);
          move || ParentActor {
            stop_parent_on_child_post_stop: false,
            child_stop_observation: None,
            child_slot: Arc::clone(&child_slot),
          }
        }),
        "parent",
      )
      .unwrap();
    system.run_until_idle();

    system.stop(&parent);
    system.run_until_idle();

    assert!(stream_events.lock().unwrap().iter().all(|event| event.message != "stopping"), "{name}");
    assert!(sink_events.lock().unwrap().iter().all(|event| event.message != "stopping"), "{name}");
  }
}

#[test]
fn terminate_during_recreation_child_wait_publishes_stopping_debug_once() {
  let settings = DebugSettings::defaults().with_lifecycle(true);
  let mut system = new_system("StoppingDebugFromRecreation", Some(setup_with_debug(settings)));
  let (stream_events, sink_events) = attach_debug_observers(&mut system);
  let parent_slot = Arc::new(Mutex::new(None));
  let child_slot = Arc::new(Mutex::new(None));
  let _grandparent = system
    .actor_of_named(
      Props::new({
        let parent_slot = Arc::clone(&parent_slot);
        let child_slot = Arc::clone(&child_slot);
        move || RestartingGrandparent { parent_slot: Arc::clone(&parent_slot), child_slot: Arc::clone(&child_slot) }
      }),
      "grandparent",
    )
    .unwrap();
  system.run_until_idle();

  let parent = parent_slot.lock().unwrap().clone().expect("parent started");
  assert!(child_slot.lock().unwrap().is_some());

  // Failing the parent triggers Recreate, which stops the child and waits with
  // WaitReason::Recreation. The child's post_stop stops the parent before the
  // child's DeathWatchNotification reaches the parent.
  parent.tell("boom", system.dead_letters());
  system.run_until_idle();

  let expected =
    CapturedDebug { source: parent.path().to_string(), class: ACTOR_LOG_CLASS, message: "stopping".to_string() };
  let stream_stopping: Vec<_> =
    stream_events.lock().unwrap().iter().filter(|event| event.message == "stopping").cloned().collect();
  let sink_stopping: Vec<_> =
    sink_events.lock().unwrap().iter().filter(|event| event.message == "stopping").cloned().collect();
  assert_eq!(stream_stopping, vec![expected.clone()]);
  assert_eq!(sink_stopping, vec![expected]);
}

// The stop of an actor that owns a function reference ends that reference in
// `finish_terminate` (#665). The `stopping` Debug belongs to the child wait in
// `terminate` alone (FaultHandling.scala:200-206): a function reference is not
// a child in `childrenRefs`, so owning one neither makes the owner wait nor
// adds a `stopping`, and the owner's child wait still publishes exactly one.
#[test]
fn function_ref_release_on_owner_stop_keeps_stopping_debug_to_the_child_wait() {
  for (name, with_child) in [("StoppingDebugFunctionRefWithChild", true), ("StoppingDebugFunctionRefOnly", false)] {
    let settings = DebugSettings::defaults().with_lifecycle(true);
    let mut system = new_system(name, Some(setup_with_debug(settings)));
    let (stream_events, sink_events) = attach_debug_observers(&mut system);
    let function_slot = Arc::new(Mutex::new(None));
    let handler_calls = Arc::new(Mutex::new(0_usize));
    let owner = system
      .actor_of_named(
        Props::new({
          let function_slot = Arc::clone(&function_slot);
          let handler_calls = Arc::clone(&handler_calls);
          move || FunctionRefOwner {
            with_child,
            function_slot: Arc::clone(&function_slot),
            handler_calls: Arc::clone(&handler_calls),
          }
        }),
        "owner",
      )
      .unwrap();
    system.run_until_idle();
    let function_ref = function_slot.lock().unwrap().clone().expect("the owner created its function ref");
    let seen = Arc::new(Mutex::new(Vec::new()));
    system
      .actor_of_named(
        Props::new({
          let target = function_ref.clone();
          let seen = Arc::clone(&seen);
          move || TerminatedRecorder { target: target.clone(), seen: Arc::clone(&seen) }
        }),
        "recorder",
      )
      .unwrap();
    system.run_until_idle();
    function_ref.tell("live", system.dead_letters());
    system.run_until_idle();
    assert_eq!(*handler_calls.lock().unwrap(), 1, "{name}");

    system.stop(&owner);
    system.run_until_idle();

    let stream_stopping: Vec<_> =
      stream_events.lock().unwrap().iter().filter(|event| event.message == "stopping").cloned().collect();
    let sink_stopping: Vec<_> =
      sink_events.lock().unwrap().iter().filter(|event| event.message == "stopping").cloned().collect();
    let expected: Vec<_> = if with_child {
      vec![CapturedDebug { source: owner.path().to_string(), class: ACTOR_LOG_CLASS, message: "stopping".to_string() }]
    } else {
      Vec::new()
    };
    assert_eq!(stream_stopping, expected, "{name}");
    assert_eq!(sink_stopping, expected, "{name}");
    assert_eq!(*seen.lock().unwrap(), vec![function_ref.clone()], "{name}");
    function_ref.tell("late", system.dead_letters());
    system.run_until_idle();
    assert_eq!(*handler_calls.lock().unwrap(), 1, "{name}");
    system.actor_of_named(Props::new(|| LeafActor), "owner").expect("the owner finished its stop");
  }
}

#[test]
fn parent_stop_before_supervise_releases_child_reservation_and_function_ref() {
  let setup = setup_with_debug(DebugSettings::defaults().with_lifecycle(true));
  let mut system = new_system("StoppingDebugPendingChildAndFunctionRef", Some(setup));
  let (stream_events, sink_events) = attach_debug_observers(&mut system);
  let supervisor = system.actor_of_named(Props::empty(), "supervisor").unwrap();
  let weak = system.downgrade();
  let strategy = SupervisorStrategy::default_strategy();
  let function_slot = Arc::new(Mutex::new(None));
  let handler_calls = Arc::new(Mutex::new(0_usize));
  let owner_props = Props::new({
    let function_slot = Arc::clone(&function_slot);
    let handler_calls = Arc::clone(&handler_calls);
    move || FunctionRefOwner {
      with_child: false,
      function_slot: Arc::clone(&function_slot),
      handler_calls: Arc::clone(&handler_calls),
    }
  });
  let owner = weak.try_spawn_child(&supervisor, owner_props, Some("owner"), strategy.clone()).unwrap();
  system.run_until_idle();
  let function_ref = function_slot.lock().unwrap().take().expect("the owner created a function ref");
  let seen = Arc::new(Mutex::new(Vec::new()));
  let recorder_props = Props::new({
    let target = function_ref.clone();
    let seen = Arc::clone(&seen);
    move || TerminatedRecorder { target: target.clone(), seen: Arc::clone(&seen) }
  });
  system.actor_of_named(recorder_props, "recorder").unwrap();
  function_ref.tell("live", system.dead_letters());
  system.run_until_idle();
  assert_eq!(*handler_calls.lock().unwrap(), 1);
  assert_eq!(system.resolve_actor_ref(&function_ref.path()), function_ref);

  let child_constructed = Arc::new(AtomicBool::new(false));
  let child_props = Props::new({
    let child_constructed = Arc::clone(&child_constructed);
    move || {
      child_constructed.store(true, Ordering::Relaxed);
      LeafActor
    }
  });
  // Stopping the nested owner queues Terminate before the spawn queues Supervise.
  system.stop(&owner);
  let child = weak.try_spawn_child(&owner, child_props, Some("child"), strategy.clone()).unwrap();
  assert_eq!(system.resolve_actor_ref(&child.path()), child);
  system.run_until_idle();

  assert!(system.is_actor_terminated(&owner));
  assert!(system.is_actor_terminated(&child));
  assert!(!child_constructed.load(Ordering::Relaxed), "the reserved child's factory ran");
  assert_ne!(system.resolve_actor_ref(&function_ref.path()), function_ref);
  for events in [stream_events, sink_events] {
    assert!(events.lock().unwrap().iter().all(|event| event.message != "stopping"));
  }

  let successor = weak.try_spawn_child(&supervisor, Props::empty(), Some("owner"), strategy.clone()).unwrap();
  let replacement =
    weak.try_spawn_child(&successor, Props::empty(), Some("child"), strategy).expect("the child name was released");
  function_ref.tell("late", system.dead_letters());
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&replacement));
  assert_eq!(*handler_calls.lock().unwrap(), 1);
  assert_eq!(*seen.lock().unwrap(), vec![function_ref]);
}

#[test]
fn stopping_a_function_ref_directly_does_not_publish_stopping_debug() {
  let settings = DebugSettings::defaults().with_lifecycle(true);
  let mut system = new_system("StoppingDebugDirectFunctionRef", Some(setup_with_debug(settings)));
  let (stream_events, sink_events) = attach_debug_observers(&mut system);
  let function_ref = system.function_ref("direct", |_: Option<&ActorRef>, _: Message| {});
  system.run_until_idle();

  system.stop(&function_ref);
  system.run_until_idle();

  assert!(stream_events.lock().unwrap().iter().all(|event| event.message != "stopping"));
  assert!(sink_events.lock().unwrap().iter().all(|event| event.message != "stopping"));
}

fn supervising_lines(events: &CapturedLog, child: &ActorRef) -> Vec<String> {
  let line = format!("now supervising {child}");
  events.lock().unwrap().iter().filter(|event| event.message == line).map(|event| event.source.clone()).collect()
}

#[test]
fn each_start_path_publishes_now_supervising_once_from_the_supervisor() {
  let settings = DebugSettings::defaults().with_lifecycle(true);
  let mut system = new_system("SupervisingDebugPaths", Some(setup_with_debug(settings)));
  let (_, sink_events) = attach_debug_observers(&mut system);
  let user_guardian = system.actor_of(Props::new(|| LeafActor)).path().parent().to_string();

  let top_level = system.actor_of_named(Props::new(|| LeafActor), "top").unwrap();
  system.run_until_idle();
  assert_eq!(supervising_lines(&sink_events, &top_level), vec![user_guardian]);

  let child_slot = Arc::new(Mutex::new(None));
  let parent = system
    .actor_of_named(
      Props::new({
        let child_slot = Arc::clone(&child_slot);
        move || ParentActor {
          stop_parent_on_child_post_stop: false,
          child_stop_observation: None,
          child_slot: Arc::clone(&child_slot),
        }
      }),
      "parent",
    )
    .unwrap();
  system.run_until_idle();
  let context_child = child_slot.lock().unwrap().clone().unwrap();
  assert_eq!(supervising_lines(&sink_events, &context_child), vec![parent.path().to_string()]);

  let weak = system.downgrade();
  let supervised = weak
    .try_spawn_child(&parent, Props::new(|| LeafActor), Some("external"), SupervisorStrategy::default_strategy())
    .unwrap();
  system.run_until_idle();
  assert_eq!(supervising_lines(&sink_events, &supervised), vec![parent.path().to_string()]);

  let system_actor = system.system_actor_of(Props::new(|| LeafActor), "under-system").unwrap();
  system.run_until_idle();
  assert_eq!(supervising_lines(&sink_events, &system_actor), vec![system_actor.path().parent().to_string()]);
}

/// A parent that starts its child in `pre_start` logs `started` before it
/// logs taking the child, as Pekko handles the child's `Supervise` after
/// `Create`.
#[test]
fn parent_logs_started_before_now_supervising_a_child_from_pre_start() {
  let settings = DebugSettings::defaults().with_lifecycle(true);
  let mut system = new_system("SupervisingDebugOrder", Some(setup_with_debug(settings)));
  let (_, sink_events) = attach_debug_observers(&mut system);
  let child_slot = Arc::new(Mutex::new(None));
  let parent = system
    .actor_of_named(
      Props::new({
        let child_slot = Arc::clone(&child_slot);
        move || ParentActor {
          stop_parent_on_child_post_stop: false,
          child_stop_observation: None,
          child_slot: Arc::clone(&child_slot),
        }
      }),
      "parent",
    )
    .unwrap();
  system.run_until_idle();
  let source = parent.path().to_string();
  let from_parent: Vec<String> = sink_events
    .lock()
    .unwrap()
    .iter()
    .filter(|event| event.source == source)
    .map(|event| event.message.split(' ').next().unwrap().to_string())
    .collect();
  assert_eq!(from_parent, vec!["started".to_string(), "now".to_string()]);
}

/// Pekko's `ActorCell.publish` drops what the event stream throws
/// (ActorCell.scala:747-750), so a synchronously called `Debug` subscriber
/// that fails on each lifecycle record of an actor - `started`, `now watched
/// by`, `stopping`, `stopped` - fails neither that actor's start and stop nor
/// the system: the watcher learns of the stop and a later actor still
/// answers (#1515).
#[test]
fn a_failing_debug_subscriber_fails_neither_the_lifecycle_nor_the_system() {
  const TIMEOUT: Duration = Duration::from_secs(3);
  let settings = DebugSettings::defaults().with_lifecycle(true);
  let mut system = ActorSystem::with_setup_and_failure_catcher(
    "lifecycleFailingSubscriber",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings),
    Arc::new(UnwindCatcher),
  );
  system.event_stream().set_log_level(LogLevel::Debug);
  let mut probe = TestProbe::new(&mut system);
  let source = system.dead_letters().path().parent().with_child("user").with_child("target").to_string();
  let failing_source = source.clone();
  let failing = system.function_ref("failingDebugSubscriber", move |_: Option<&ActorRef>, message: Message| {
    assert!(
      !message.downcast_ref::<Debug>().is_some_and(|event| event.log_source() == failing_source),
      "the Debug subscriber fails"
    );
  });
  assert!(system.event_stream().subscribe(Some(failing), EventClass::of::<Debug>()));

  let target = system.actor_of_named(Props::new(|| LeafActor), "target").expect("the target starts");
  assert_eq!(target.path().to_string(), source);
  probe.watch(&target);
  system.stop(&target);
  let terminated = probe.expect_msg_terminated_within(TIMEOUT);
  assert_eq!(terminated.target(), &target);

  let later = system.actor_of(Props::new(|| LeafActor));
  later.tell(Identify::new(1_i32), probe.ref_handle());
  let answer = probe.fish_for_message(TIMEOUT, |message| message.is::<ActorIdentity>());
  assert_eq!(answer.downcast_ref::<ActorIdentity>().and_then(ActorIdentity::actor_ref), Some(&later));
}
