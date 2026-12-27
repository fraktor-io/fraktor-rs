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

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, FailureKind, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::{management::GetRoutees, management::Routees, Routee};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
fn new_system() -> ActorSystem {
  ActorSystem::with_failure_catcher("PropsWithContextSpec", Arc::new(ChannelBoundary::new()), Arc::new(UnwindCatcher))
}

#[derive(Clone, Debug)]
struct Ping(ActorRef);

#[derive(Clone)]
struct Spawn(Props);

#[derive(Clone, Debug)]
struct Watch(ActorRef);

#[derive(Clone, Debug)]
struct Boom;

struct SupervisorActor {
  strategy: SupervisorStrategy,
  reply_to: ActorRef,
}

impl Actor for SupervisorActor {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(spawn) = message.downcast_ref::<Spawn>() {
      let child = context.actor_of(spawn.0.clone(), "supervised").expect("spawn supervised child");
      context.tell(&self.reply_to, child);
    };
    Ok(())
  }
}

struct RecorderActor {
  events: Arc<Mutex<Vec<String>>>,
}

impl Actor for RecorderActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(watch) = message.downcast_ref::<Watch>() {
      context.watch(&watch.0)?;
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.events.lock().unwrap().push(format!("terminated:{}", terminated.target().path().name()));
    } else if let Some(text) = message.downcast_ref::<String>() {
      self.events.lock().unwrap().push(text.clone());
    };
    Ok(())
  }
}

struct ChildActor {
  generation: usize,
  events: Arc<Mutex<Vec<String>>>,
}

impl Actor for ChildActor {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.events.lock().unwrap().push(format!("child-pre-start:{}", self.generation));
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.events.lock().unwrap().push(format!("child-post-stop:{}", self.generation));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(ping) = message.downcast_ref::<Ping>() {
      context.tell(&ping.0, format!("pong:{}", self.generation));
    } else if message.is::<Boom>() {
      panic!("child boom");
    };
    Ok(())
  }
}

#[test]
fn constructor_spawns_child_via_context_before_pre_start() {
  struct Parent {
    child: ActorRef,
    events: Arc<Mutex<Vec<String>>>,
  }

  impl Actor for Parent {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      assert!(context.child("child-1").is_some(), "child created in constructor must be visible in pre_start");
      self.events.lock().unwrap().push("parent-pre-start".to_string());
      Ok(())
    }

    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(ping) = message.downcast_ref::<Ping>() {
        context.tell(&self.child, ping.clone());
      };
      Ok(())
    }
  }

  let mut system = new_system();
  let events = Arc::new(Mutex::new(Vec::new()));
  let probe_events = Arc::clone(&events);
  let probe = system.actor_of(Props::new(move || RecorderActor { events: Arc::clone(&probe_events) }));

  let parent_events = Arc::clone(&events);
  let parent = system.actor_of(Props::with_context(move |context| {
    let child_events = Arc::clone(&parent_events);
    let child = context
      .actor_of(Props::new(move || ChildActor { generation: 0, events: Arc::clone(&child_events) }), "child-1")
      .expect("constructor must spawn child");
    parent_events.lock().unwrap().push("parent-ctor".to_string());
    Parent { child, events: Arc::clone(&parent_events) }
  }));

  system.run_until_idle();
  parent.tell(Ping(probe), system.dead_letters());
  system.run_until_idle();

  let log = events.lock().unwrap().clone();
  let ctor_pos = log.iter().position(|entry| entry == "parent-ctor").expect("ctor recorded");
  let pre_start_pos = log.iter().position(|entry| entry == "parent-pre-start").expect("pre_start recorded");
  assert!(ctor_pos < pre_start_pos, "constructor must run before pre_start: {log:?}");
  assert!(log.iter().any(|entry| entry == "pong:0"), "child spawned in constructor must answer messages: {log:?}");
}

#[test]
fn duplicate_child_name_in_constructor_stops_created_child_and_skips_pre_start_and_post_stop() {
  struct FailingParent {
    pre_start_calls: Arc<AtomicUsize>,
    post_stop_calls: Arc<AtomicUsize>,
  }

  impl Actor for FailingParent {
    fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      self.pre_start_calls.fetch_add(1, Ordering::SeqCst);
      Ok(())
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.post_stop_calls.fetch_add(1, Ordering::SeqCst);
      Ok(())
    }

    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  let mut system = new_system();
  let events = Arc::new(Mutex::new(Vec::new()));
  let pre_start_calls = Arc::new(AtomicUsize::new(0));
  let post_stop_calls = Arc::new(AtomicUsize::new(0));
  let duplicate_err_seen = Arc::new(AtomicBool::new(false));
  let first_child_slot: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));

  let watcher_events = Arc::clone(&events);
  let watcher = system.actor_of(Props::new(move || RecorderActor { events: Arc::clone(&watcher_events) }));

  let ctor_events = Arc::clone(&events);
  let ctor_pre_start = Arc::clone(&pre_start_calls);
  let ctor_post_stop = Arc::clone(&post_stop_calls);
  let ctor_dup_seen = Arc::clone(&duplicate_err_seen);
  let ctor_child_slot = Arc::clone(&first_child_slot);
  let ctor_watcher = watcher.clone();

  let parent = system.actor_of(Props::with_context(move |context| {
    let child_events = Arc::clone(&ctor_events);
    let first = context
      .actor_of(Props::new(move || ChildActor { generation: 0, events: Arc::clone(&child_events) }), "dup")
      .expect("first child succeeds");
    *ctor_child_slot.lock().unwrap() = Some(first.clone());
    context.tell(&ctor_watcher, Watch(first));

    let second = context.actor_of(Props::empty(), "dup");
    if matches!(second, Err(ActorCreationError::InvalidName(_))) {
      ctor_dup_seen.store(true, Ordering::SeqCst);
    }
    second.expect("duplicate child name must fail constructor");

    FailingParent { pre_start_calls: Arc::clone(&ctor_pre_start), post_stop_calls: Arc::clone(&ctor_post_stop) }
  }));
  watcher.tell(Watch(parent), system.dead_letters());
  system.run_until_idle();

  assert!(duplicate_err_seen.load(Ordering::SeqCst), "second actor_of with same name must return InvalidName");
  assert_eq!(pre_start_calls.load(Ordering::SeqCst), 0, "pre_start must not run on constructor failure");
  assert_eq!(post_stop_calls.load(Ordering::SeqCst), 0, "post_stop must not run when constructor never completed");
  let log = events.lock().unwrap().clone();
  assert!(
    log.iter().any(|entry| entry == "child-post-stop:0"),
    "child created before constructor panic must be stopped: {log:?}"
  );
  assert!(log.iter().any(|entry| entry == "terminated:dup"), "watcher must observe partial child termination: {log:?}");
  assert!(
    log.iter().any(|entry| entry.starts_with("terminated:") && entry != "terminated:dup"),
    "watcher must observe failed parent termination: {log:?}"
  );
}

#[test]
fn restart_after_constructor_failure_stops_partial_child_and_allows_name_reuse() {
  struct RetryingParent {
    child: ActorRef,
    pre_start_calls: Arc<AtomicUsize>,
  }

  impl Actor for RetryingParent {
    fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      self.pre_start_calls.fetch_add(1, Ordering::SeqCst);
      Ok(())
    }

    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(ping) = message.downcast_ref::<Ping>() {
        context.tell(&self.child, ping.clone());
      };
      Ok(())
    }
  }

  let mut system = new_system();
  let events = Arc::new(Mutex::new(Vec::new()));
  let pre_start_calls = Arc::new(AtomicUsize::new(0));
  let attempts = Arc::new(AtomicUsize::new(0));
  let supervised_slot: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));

  let probe_events = Arc::clone(&events);
  let probe = system.actor_of(Props::new(move || RecorderActor { events: Arc::clone(&probe_events) }));

  let slot_for_collector = Arc::clone(&supervised_slot);
  let collector = system.actor_of(Props::new(move || {
    struct Collector(Arc<Mutex<Option<ActorRef>>>);
    impl Actor for Collector {
      fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
        if let Some(actor_ref) = message.downcast_ref::<ActorRef>() {
          *self.0.lock().unwrap() = Some(actor_ref.clone());
        };
        Ok(())
      }
    }
    Collector(Arc::clone(&slot_for_collector))
  }));

  let supervisor = system.actor_of(Props::new(move || SupervisorActor {
    strategy: SupervisorStrategy::one_for_one_restarting_initialization_failures(3),
    reply_to: collector.clone(),
  }));

  let ctor_events = Arc::clone(&events);
  let ctor_pre_start = Arc::clone(&pre_start_calls);
  let ctor_attempts = Arc::clone(&attempts);
  let child_props = Props::with_context(move |context| {
    let attempt = ctor_attempts.fetch_add(1, Ordering::SeqCst);
    let worker_events = Arc::clone(&ctor_events);
    let worker = context
      .actor_of(Props::new(move || ChildActor { generation: attempt, events: Arc::clone(&worker_events) }), "worker")
      .expect("worker name must be available after previous partial child stopped");
    assert!(attempt != 0, "first constructor attempt fails after creating worker");
    RetryingParent { child: worker, pre_start_calls: Arc::clone(&ctor_pre_start) }
  });

  supervisor.tell(Spawn(child_props), system.dead_letters());
  system.run_until_idle();

  let target = supervised_slot.lock().unwrap().clone().expect("supervised actor created");
  target.tell(Ping(probe), system.dead_letters());
  system.run_until_idle();

  assert_eq!(attempts.load(Ordering::SeqCst), 2, "constructor must be retried once");
  assert_eq!(pre_start_calls.load(Ordering::SeqCst), 1, "pre_start must run only for the succeeding attempt");
  let log = events.lock().unwrap().clone();
  assert!(
    log.iter().any(|entry| entry == "child-post-stop:0"),
    "partial child from failed attempt 0 must be stopped before retry: {log:?}"
  );
  assert!(log.iter().any(|entry| entry == "pong:1"), "retried attempt 1 child must answer messages: {log:?}");
}

#[test]
fn normal_restart_reinvokes_constructor_and_recreates_child() {
  struct RestartableParent {
    child: ActorRef,
    post_restart_calls: Arc<AtomicUsize>,
  }

  impl Actor for RestartableParent {
    fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      self.post_restart_calls.fetch_add(1, Ordering::SeqCst);
      self.pre_start(context)?;
      Ok(())
    }

    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(ping) = message.downcast_ref::<Ping>() {
        context.tell(&self.child, ping.clone());
      } else if message.is::<Boom>() {
        panic!("parent boom");
      };
      Ok(())
    }
  }

  let mut system = new_system();
  let events = Arc::new(Mutex::new(Vec::new()));
  let generation = Arc::new(AtomicUsize::new(0));
  let post_restart_calls = Arc::new(AtomicUsize::new(0));

  let probe_events = Arc::clone(&events);
  let probe = system.actor_of(Props::new(move || RecorderActor { events: Arc::clone(&probe_events) }));

  let ctor_events = Arc::clone(&events);
  let ctor_gen = Arc::clone(&generation);
  let ctor_post_restart = Arc::clone(&post_restart_calls);
  let parent = system.actor_of(Props::with_context(move |context| {
    let current = ctor_gen.fetch_add(1, Ordering::SeqCst);
    let child_events = Arc::clone(&ctor_events);
    let child = context
      .actor_of(Props::new(move || ChildActor { generation: current, events: Arc::clone(&child_events) }), "child")
      .expect("child created in constructor");
    RestartableParent { child, post_restart_calls: Arc::clone(&ctor_post_restart) }
  }));

  system.run_until_idle();
  parent.tell(Ping(probe.clone()), system.dead_letters());
  system.run_until_idle();

  parent.tell(Boom, system.dead_letters());
  system.run_until_idle();

  parent.tell(Ping(probe), system.dead_letters());
  system.run_until_idle();

  assert_eq!(generation.load(Ordering::SeqCst), 2, "constructor must run again on restart");
  assert_eq!(post_restart_calls.load(Ordering::SeqCst), 1, "post_restart must run once");
  let log = events.lock().unwrap().clone();
  assert!(log.iter().any(|entry| entry == "pong:0"), "initial child must answer before restart: {log:?}");
  assert!(log.iter().any(|entry| entry == "child-post-stop:0"), "initial child must stop during pre_restart: {log:?}");
  assert!(log.iter().any(|entry| entry == "pong:1"), "recreated child must answer after restart: {log:?}");
}

#[test]
fn child_created_in_constructor_uses_parent_custom_supervisor_strategy() {
  struct StopOnFailureParent {
    child: ActorRef,
  }

  impl Actor for StopOnFailureParent {
    fn supervisor_strategy(&self) -> SupervisorStrategy {
      SupervisorStrategy::one_for_one(3).with_decider(|_child, cause| match cause.kind() {
        | FailureKind::MessageHandling => Directive::Stop,
        | _ => Directive::Restart,
      })
    }

    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message.is::<Boom>() {
        context.tell(&self.child, Boom);
      };
      Ok(())
    }
  }

  let mut system = new_system();
  let events = Arc::new(Mutex::new(Vec::new()));
  let watcher_events = Arc::clone(&events);
  let watcher = system.actor_of(Props::new(move || RecorderActor { events: Arc::clone(&watcher_events) }));

  let ctor_events = Arc::clone(&events);
  let ctor_watcher = watcher;
  let parent = system.actor_of(Props::with_context(move |context| {
    let child_events = Arc::clone(&ctor_events);
    let child = context
      .actor_of(Props::new(move || ChildActor { generation: 0, events: Arc::clone(&child_events) }), "child")
      .expect("spawn child in constructor");
    context.tell(&ctor_watcher, Watch(child.clone()));
    StopOnFailureParent { child }
  }));

  system.run_until_idle();
  parent.tell(Boom, system.dead_letters());
  system.run_until_idle();

  let log = events.lock().unwrap().clone();
  assert!(
    log.iter().any(|entry| entry == "terminated:child"),
    "custom Stop strategy must stop child created in constructor: {log:?}"
  );
  let pre_start_count = log.iter().filter(|entry| entry.as_str() == "child-pre-start:0").count();
  assert_eq!(pre_start_count, 1, "stopped child must not be restarted: {log:?}");
}

#[test]
fn constructor_can_change_behavior_before_first_message() {
  struct InitialActor;

  impl Actor for InitialActor {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(ping) = message.downcast_ref::<Ping>() {
        context.tell(&ping.0, "initial".to_string());
      };
      Ok(())
    }
  }

  let mut system = new_system();
  let events = Arc::new(Mutex::new(Vec::new()));
  let probe_events = Arc::clone(&events);
  let probe = system.actor_of(Props::new(move || RecorderActor { events: Arc::clone(&probe_events) }));

  let actor = system.actor_of(Props::with_context(|context| {
    context.change_behavior(|ctx, msg| {
      if let Some(ping) = msg.downcast_ref::<Ping>() {
        ctx.tell(&ping.0, "replaced-in-ctor".to_string());
      };
      Ok(())
    });
    InitialActor
  }));

  system.run_until_idle();
  actor.tell(Ping(probe), system.dead_letters());
  system.run_until_idle();

  let log = events.lock().unwrap().clone();
  assert_eq!(log, vec!["replaced-in-ctor".to_string()]);
}

/// Collects every `ActorRef` it receives, in order.
struct RefCollector(Arc<Mutex<Vec<ActorRef>>>);

impl Actor for RefCollector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(actor_ref) = message.downcast_ref::<ActorRef>() {
      self.0.lock().unwrap().push(actor_ref.clone());
    };
    Ok(())
  }
}

// Pekko: `Pool.newRoutee` (`RouterConfig.scala:211-212`) starts each routee with
// `context.actorOf(routeeProps)` on the router's cell, so a routee's
// constructor runs once per routee, after the routee is installed, and its
// `context.self` is the routee below the router.
#[test]
fn pool_routee_constructor_runs_once_per_routee_and_sees_its_installed_reference_below_the_router() {
  struct PoolRoutee;

  impl Actor for PoolRoutee {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  let mut system = new_system();
  let seen: Arc<Mutex<Vec<ActorRef>>> = Arc::new(Mutex::new(Vec::new()));
  let ctor_seen = Arc::clone(&seen);
  let router = system.actor_of(
    Props::with_context(move |context| {
      ctor_seen.lock().unwrap().push(context.self_ref());
      PoolRoutee
    })
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 3)),
  );
  let ask = router.ask(GetRoutees);
  system.run_until_idle();

  let reply = ask
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .expect("the router answers GetRoutees");
  let routees = reply.downcast_ref::<Routees>().expect("the reply is Routees").clone();
  let listed: Vec<ActorRef> = routees
    .routees()
    .iter()
    .filter_map(|routee| match routee {
      | Routee::ActorRef(actor_ref) => Some(actor_ref.clone()),
      | _ => None,
    })
    .collect();
  let seen = seen.lock().unwrap().clone();

  assert_eq!(listed.len(), 3, "the pool lists its three routees: {listed:?}");
  assert_eq!(seen.len(), 3, "each routee constructor runs exactly once: {seen:?}");
  for (index, self_ref) in seen.iter().enumerate() {
    assert_eq!(self_ref.path().parent(), router.path(), "routee {index} is a child of the router");
    assert!(listed.contains(self_ref), "routee {index} sees the reference the router installed: {self_ref:?}");
    assert!(!seen[..index].contains(self_ref), "routee {index} is a distinct routee: {seen:?}");
  }
}

// Pekko: the default decider stops on `ActorInitializationException`; the
// children the failed constructor already started are stopped, and the name
// the parent reserved for the failed actor (`dungeon/Children.scala:313-351`)
// is free again once it has terminated.
#[test]
fn stopped_constructor_failure_stops_partial_child_and_releases_the_failed_actors_name() {
  struct StartedParent {
    child: ActorRef,
  }

  impl Actor for StartedParent {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(ping) = message.downcast_ref::<Ping>() {
        context.tell(&self.child, ping.clone());
      };
      Ok(())
    }
  }

  let mut system = new_system();
  let events = Arc::new(Mutex::new(Vec::new()));
  let spawned: Arc<Mutex<Vec<ActorRef>>> = Arc::new(Mutex::new(Vec::new()));
  let attempts = Arc::new(AtomicUsize::new(0));

  let probe_events = Arc::clone(&events);
  let probe = system.actor_of(Props::new(move || RecorderActor { events: Arc::clone(&probe_events) }));
  let collector_slot = Arc::clone(&spawned);
  let collector = system.actor_of(Props::new(move || RefCollector(Arc::clone(&collector_slot))));
  let supervisor = system.actor_of(Props::new(move || SupervisorActor {
    strategy: SupervisorStrategy::default_strategy(),
    reply_to: collector.clone(),
  }));

  let ctor_events = Arc::clone(&events);
  let ctor_attempts = Arc::clone(&attempts);
  let child_props = Props::with_context(move |context| {
    let attempt = ctor_attempts.fetch_add(1, Ordering::SeqCst);
    let worker_events = Arc::clone(&ctor_events);
    let worker = context
      .actor_of(Props::new(move || ChildActor { generation: attempt, events: Arc::clone(&worker_events) }), "worker")
      .expect("the worker starts");
    assert!(attempt != 0, "the first constructor fails after creating its worker");
    StartedParent { child: worker }
  });

  supervisor.tell(Spawn(child_props.clone()), system.dead_letters());
  system.run_until_idle();
  supervisor.tell(Spawn(child_props), system.dead_letters());
  system.run_until_idle();

  let refs = spawned.lock().unwrap().clone();
  assert_eq!(refs.len(), 2, "the supervisor reuses the name `supervised` after the failed actor stopped: {refs:?}");
  assert_ne!(refs[0], refs[1], "the second actor is a new reference");
  assert_eq!(refs[1].path().name(), "supervised");

  refs[1].tell(Ping(probe), system.dead_letters());
  system.run_until_idle();

  assert_eq!(attempts.load(Ordering::SeqCst), 2, "each spawn runs the constructor once");
  let log = events.lock().unwrap().clone();
  assert!(log.iter().any(|entry| entry == "child-post-stop:0"), "the failed constructor's worker is stopped: {log:?}");
  assert!(log.iter().any(|entry| entry == "pong:1"), "the second actor's worker answers: {log:?}");
}
