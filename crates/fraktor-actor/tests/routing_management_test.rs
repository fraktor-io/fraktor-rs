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

//! Regression tests for router management messages, `GroupRouterConfig`,
//! `Routee::ActorSelection`, `Props` Pool/Group mutual exclusion, and
//! `router_lifecycle.qnt` lifecycle invariants (refs #269).

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::GroupKind;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext, ActorCreationError, DeadLetter, GroupRouterConfig, PoisonPill, PoolKind, Props, RouterConfig,
  Terminated, UnhandledMessage,
};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::{AddRoutee, AdjustPoolSize, GetRoutees, RemoveRoutee, Routee, Routees};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
fn new_system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

struct RecordingActor {
  counts: Arc<Mutex<BTreeMap<String, usize>>>,
  stopped: Arc<Mutex<Vec<String>>>,
}

impl Actor for RecordingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<u32>() || message.is::<&'static str>() {
      *self.counts.lock().unwrap().entry(context.self_ref().path().to_string()).or_insert(0) += 1;
    };
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.stopped.lock().unwrap().push(context.self_ref().path().to_string());
    Ok(())
  }
}

struct WatcherActor {
  target: ActorRef,
  terminated: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for WatcherActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.target);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(t) = message.downcast_ref::<Terminated>() {
      self.terminated.lock().unwrap().push(t.target().clone());
    };
    Ok(())
  }
}

struct UnhandledCollector {
  recipients: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for UnhandledCollector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(u) = message.downcast_ref::<UnhandledMessage>() {
      self.recipients.lock().unwrap().push(u.recipient().clone());
    };
    Ok(())
  }
}

struct DeadLetterCollector {
  count: Arc<Mutex<usize>>,
}

impl Actor for DeadLetterCollector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<DeadLetter>() {
      *self.count.lock().unwrap() += 1;
    };
    Ok(())
  }
}

#[test]
fn props_pool_and_group_router_are_mutually_exclusive() {
  let pool = RouterConfig::new(PoolKind::RoundRobin, 2);
  let group = GroupRouterConfig::new(GroupKind::RoundRobin, vec!["/user/w1".into()]);

  let props = Props::empty().with_router(pool.clone()).with_group_router(group.clone());
  assert!(props.router().is_none());
  assert_eq!(props.group_router(), Some(&group));

  let props = props.with_router(pool.clone());
  assert_eq!(props.router(), Some(&pool));
  assert!(props.group_router().is_none());
}

#[test]
fn actor_selection_implements_clone_debug_eq_and_routee_sending() {
  let mut system = new_system("SelectionTraits");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));
  let worker = system
    .actor_of_named(
      Props::new({
        let counts = Arc::clone(&counts);
        let stopped = Arc::clone(&stopped);
        move || RecordingActor { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
      }),
      "target",
    )
    .expect("target spawns");

  let path = ActorPath::from_string(&worker.path().to_string()).unwrap();
  let sel1 = system.actor_selection(&path);
  let sel2 = sel1.clone();
  assert_eq!(sel1, sel2);
  assert!(format!("{sel1:?}").contains("ActorSelection"));

  let routee1 = Routee::ActorSelection(sel1);
  let routee2 = Routee::ActorSelection(sel2);
  assert_eq!(routee1, routee2);

  routee1.send(Message::new("via-routee"), system.dead_letters());
  system.run_until_idle();
  assert_eq!(counts.lock().unwrap().get(&worker.path().to_string()).copied(), Some(1));
}

#[test]
fn group_router_does_not_watch_external_routees_and_survives_their_stop() {
  let mut system = new_system("GroupNoWatch");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));
  let terminated = Arc::new(Mutex::new(Vec::new()));

  let w1 = system
    .actor_of_named(
      Props::new({
        let counts = Arc::clone(&counts);
        let stopped = Arc::clone(&stopped);
        move || RecordingActor { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
      }),
      "w1",
    )
    .expect("w1 spawns");

  let router = system
    .actor_of(Props::empty().with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, vec!["/user/w1".into()])));
  let _watcher = system.actor_of(Props::new({
    let router = router.clone();
    let terminated = Arc::clone(&terminated);
    move || WatcherActor { target: router.clone(), terminated: Arc::clone(&terminated) }
  }));
  system.run_until_idle();

  w1.tell(PoisonPill, system.dead_letters());
  system.run_until_idle();

  assert_eq!(stopped.lock().unwrap().len(), 1);
  assert!(terminated.lock().unwrap().is_empty(), "group router must not stop when external routee stops");

  let ask = router.ask(GetRoutees);
  system.run_until_idle();
  let reply = ask
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .expect("group router still responds");
  assert_eq!(reply.downcast_ref::<Routees>().unwrap().routees().len(), 1);
}

#[test]
fn group_router_stops_when_all_routees_removed_via_remove_routee() {
  let mut system = new_system("GroupRemoveAllStops");
  let terminated = Arc::new(Mutex::new(Vec::new()));

  let router = system
    .actor_of(Props::empty().with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, vec!["/user/w1".into()])));
  let _watcher = system.actor_of(Props::new({
    let router = router.clone();
    let terminated = Arc::clone(&terminated);
    move || WatcherActor { target: router.clone(), terminated: Arc::clone(&terminated) }
  }));
  system.run_until_idle();

  let ask = router.ask(GetRoutees);
  system.run_until_idle();
  let routees = ask
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .unwrap()
    .downcast_ref::<Routees>()
    .unwrap()
    .clone();
  assert_eq!(routees.routees().len(), 1);

  router.tell(RemoveRoutee::new(routees.routees()[0].clone()), system.dead_letters());
  system.run_until_idle();

  assert_eq!(terminated.lock().unwrap().as_slice(), &[router]);
}

#[test]
fn group_router_ignores_adjust_pool_size_as_unhandled() {
  let mut system = new_system("GroupAdjustUnhandled");
  let unhandled = Arc::new(Mutex::new(Vec::new()));
  let collector = system.actor_of(Props::new({
    let unhandled = Arc::clone(&unhandled);
    move || UnhandledCollector { recipients: Arc::clone(&unhandled) }
  }));
  assert!(system.event_stream().subscribe(Some(collector), EventClass::of::<UnhandledMessage>()));

  let router = system
    .actor_of(Props::empty().with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, vec!["/user/w1".into()])));
  system.run_until_idle();

  router.tell(AdjustPoolSize::new(2), system.dead_letters());
  let ask = router.ask(GetRoutees);
  system.run_until_idle();

  let reply = ask.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).unwrap();
  assert_eq!(reply.downcast_ref::<Routees>().unwrap().routees().len(), 1);
  assert_eq!(unhandled.lock().unwrap().as_slice(), &[router]);
}

#[test]
fn group_router_rejects_balancing_head_dispatcher() {
  let dispatchers = Dispatchers::new(vec![DispatcherConfig { id: "bal-disp".into(), kind: DispatcherKind::Balancing }]);
  let setup = ActorSystemSetup::empty().with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("GroupBalancingReject", Arc::new(ChannelBoundary::new()), setup);

  let result = system.actor_of_named(
    Props::empty().with_group_router(
      GroupRouterConfig::new(GroupKind::Broadcast, vec!["/user/w1".into()]).with_router_dispatcher("bal-disp"),
    ),
    "bad-group",
  );
  assert!(matches!(result, Err(ActorCreationError::Configuration(_))));
}

#[test]
fn remove_routee_stops_pool_child_but_not_external_actor_ref() {
  let mut system = new_system("RemoveChildVsExternal");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));

  let external = system
    .actor_of_named(
      Props::new({
        let counts = Arc::clone(&counts);
        let stopped = Arc::clone(&stopped);
        move || RecordingActor { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
      }),
      "external",
    )
    .expect("external spawns");

  let router = system.actor_of(
    Props::new({
      let counts = Arc::clone(&counts);
      let stopped = Arc::clone(&stopped);
      move || RecordingActor { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
    })
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 2)),
  );
  let dead_letters = system.dead_letters();

  let ext_routee = Routee::ActorRef(external.clone());
  router.tell(AddRoutee::new(ext_routee.clone()), dead_letters.clone());
  router.tell(AddRoutee::new(ext_routee.clone()), dead_letters.clone());
  let ask1 = router.ask(GetRoutees);
  system.run_until_idle();
  let r1 = ask1
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .unwrap()
    .downcast_ref::<Routees>()
    .unwrap()
    .clone();
  // AddRoutee appends without deduplication: 2 children + 2 duplicates of external = 4.
  assert_eq!(r1.routees().len(), 4);

  // RemoveRoutee removes all matching entries and does NOT stop external ActorRef.
  router.tell(RemoveRoutee::new(ext_routee), dead_letters.clone());
  let ask2 = router.ask(GetRoutees);
  system.run_until_idle();
  let r2 = ask2
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .unwrap()
    .downcast_ref::<Routees>()
    .unwrap()
    .clone();
  assert_eq!(r2.routees().len(), 2);
  assert!(stopped.lock().unwrap().is_empty(), "external routee must not be stopped");

  // Removing a pool child routee DOES send PoisonPill and stop that child.
  let first_child = r2.routees()[0].clone();
  router.tell(RemoveRoutee::new(first_child), dead_letters);
  system.run_until_idle();
  assert_eq!(stopped.lock().unwrap().len(), 1);
}

#[test]
fn random_group_delivers_messages_to_external_routees() {
  let mut system = new_system("RandomGroupDelivery");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));

  for name in ["r1", "r2", "r3"] {
    let counts = Arc::clone(&counts);
    let stopped = Arc::clone(&stopped);
    system
      .actor_of_named(
        Props::new(move || RecordingActor { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }),
        name,
      )
      .expect("random group worker spawns");
  }

  let router = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(
    GroupKind::Random,
    vec!["/user/r1".into(), "/user/r2".into(), "/user/r3".into()],
  )));

  let dead_letters = system.dead_letters();
  for i in 0..60u32 {
    router.tell(i, dead_letters.clone());
  }
  system.run_until_idle();

  let counts = counts.lock().unwrap();
  assert_eq!(counts.values().sum::<usize>(), 60);
  assert_eq!(counts.len(), 3);
}

#[test]
fn stopped_router_forwards_subsequent_messages_to_dead_letters() {
  let mut system = new_system("StoppedRouterDeadLetters");
  let dl_count = Arc::new(Mutex::new(0usize));
  let collector = system.actor_of(Props::new({
    let dl_count = Arc::clone(&dl_count);
    move || DeadLetterCollector { count: Arc::clone(&dl_count) }
  }));
  assert!(system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>()));

  let router = system
    .actor_of(Props::empty().with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, vec!["/user/w1".into()])));
  system.run_until_idle();

  let dead_letters = system.dead_letters();
  router.tell(PoisonPill, dead_letters.clone());
  system.run_until_idle();

  let before = *dl_count.lock().unwrap();
  router.tell(GetRoutees, dead_letters.clone());
  router.tell("after-stop", dead_letters);
  system.run_until_idle();

  assert!(*dl_count.lock().unwrap() >= before + 2);
}

#[test]
fn group_router_watches_added_actor_ref_routee_and_stops_when_all_removed() {
  let mut system = new_system("GroupWatchAddedRef");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));
  let terminated = Arc::new(Mutex::new(Vec::new()));

  let external = system
    .actor_of_named(
      Props::new({
        let counts = Arc::clone(&counts);
        let stopped = Arc::clone(&stopped);
        move || RecordingActor { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
      }),
      "ext-watched",
    )
    .expect("external spawns");

  let router =
    system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, Vec::new())));
  let _watcher = system.actor_of(Props::new({
    let router = router.clone();
    let terminated = Arc::clone(&terminated);
    move || WatcherActor { target: router.clone(), terminated: Arc::clone(&terminated) }
  }));
  system.run_until_idle();

  let dead_letters = system.dead_letters();
  router.tell(AddRoutee::new(Routee::ActorRef(external.clone())), dead_letters.clone());
  system.run_until_idle();

  external.tell(PoisonPill, dead_letters);
  system.run_until_idle();

  assert_eq!(terminated.lock().unwrap().as_slice(), &[router]);
}

#[test]
fn group_router_resolves_relative_and_full_uri_paths() {
  let mut system = new_system("GroupRelativeAndUri");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));

  let w1 = system
    .actor_of_named(
      Props::new({
        let counts = Arc::clone(&counts);
        let stopped = Arc::clone(&stopped);
        move || RecordingActor { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
      }),
      "w1",
    )
    .expect("w1 spawns");
  let w2 = system
    .actor_of_named(
      Props::new({
        let counts = Arc::clone(&counts);
        let stopped = Arc::clone(&stopped);
        move || RecordingActor { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
      }),
      "w2",
    )
    .expect("w2 spawns");

  let router = system.actor_of(
    Props::empty()
      .with_group_router(GroupRouterConfig::new(GroupKind::Broadcast, vec!["../w1".into(), w2.path().to_string()])),
  );

  router.tell("hello", system.dead_letters());
  system.run_until_idle();

  let counts = counts.lock().unwrap();
  assert_eq!(counts.get(&w1.path().to_string()).copied(), Some(1));
  assert_eq!(counts.get(&w2.path().to_string()).copied(), Some(1));
}

#[test]
fn group_router_rejects_undefined_head_dispatcher() {
  let dispatchers =
    Dispatchers::new(vec![DispatcherConfig { id: "pinned-dispatcher".to_string(), kind: DispatcherKind::Pinned }]);
  let setup = ActorSystemSetup::empty().with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("GroupUndefinedDispatcher", Arc::new(ChannelBoundary::new()), setup);

  let default_routee = system.actor_of_named(
    Props::empty().with_group_router(
      GroupRouterConfig::new(GroupKind::RoundRobin, vec!["/user/w1".into()])
        .with_router_dispatcher("missing-dispatcher"),
    ),
    "bad-group-disp",
  );
  match default_routee {
    | Err(ActorCreationError::Configuration(error)) => {
      assert!(
        error.to_string().contains("Dispatcher [pekko.actor.default-dispatcher] not configured for router of"),
        "unexpected message: {error}"
      );
      assert!(!error.to_string().contains("missing-dispatcher"), "unexpected message: {error}");
    },
    | other => panic!("expected Configuration error, got {other:?}"),
  }

  // Registering `pinned-dispatcher` ensures this assertion holds both now and
  // once Group routee dispatcher validation is aligned with Pekko (#421).
  let explicit_routee = system.actor_of_named(
    Props::empty().with_dispatcher("pinned-dispatcher").with_group_router(
      GroupRouterConfig::new(GroupKind::RoundRobin, vec!["/user/w1".into()])
        .with_router_dispatcher("missing-dispatcher"),
    ),
    "bad-group-disp-explicit",
  );
  match explicit_routee {
    | Err(ActorCreationError::Configuration(error)) => {
      assert!(
        error.to_string().contains("Dispatcher [pinned-dispatcher] not configured for router of"),
        "unexpected message: {error}"
      );
      assert!(!error.to_string().contains("missing-dispatcher"), "unexpected message: {error}");
    },
    | other => panic!("expected Configuration error, got {other:?}"),
  }
}

// Pekko `Props.dispatcher` reads `NoDispatcherGiven` (`""`) as
// `Dispatchers.DefaultDispatcherId`, so `ActorRefProvider.scala:737` names the
// default dispatcher for an empty routee dispatcher (#421).
#[test]
fn undefined_head_dispatcher_names_default_for_empty_routee_dispatcher() {
  let mut system = new_system("EmptyRouteeUndefinedHead");
  let pool = Props::empty()
    .with_dispatcher("")
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 2).with_router_dispatcher("missing-dispatcher"));
  let group = Props::empty().with_dispatcher("").with_group_router(
    GroupRouterConfig::new(GroupKind::RoundRobin, vec!["/user/w1".into()]).with_router_dispatcher("missing-dispatcher"),
  );
  for (name, props) in [("empty-routee-pool", pool), ("empty-routee-group", group)] {
    match system.actor_of_named(props, name) {
      | Err(ActorCreationError::Configuration(error)) => {
        assert!(
          error.to_string().contains("Dispatcher [pekko.actor.default-dispatcher] not configured for router of"),
          "{name}: unexpected message: {error}"
        );
        assert!(!error.to_string().contains("missing-dispatcher"), "{name}: unexpected message: {error}");
      },
      | other => panic!("{name}: expected Configuration error, got {other:?}"),
    }
  }
}

#[test]
fn empty_pool_adjust_pool_size_zero_and_negative_do_not_spawn_routees() {
  let mut system = new_system("EmptyPoolAdjustZeroNeg");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));

  let router = system.actor_of(
    Props::new({
      let counts = Arc::clone(&counts);
      let stopped = Arc::clone(&stopped);
      move || RecordingActor { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
    })
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 0)),
  );
  let dead_letters = system.dead_letters();

  router.tell(AdjustPoolSize::new(0), dead_letters.clone());
  let ask0 = router.ask(GetRoutees);
  system.run_until_idle();
  assert_eq!(
    ask0
      .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
      .unwrap()
      .downcast_ref::<Routees>()
      .unwrap()
      .routees()
      .len(),
    0
  );

  router.tell(AdjustPoolSize::new(-1), dead_letters.clone());
  let ask_neg = router.ask(GetRoutees);
  system.run_until_idle();
  assert_eq!(
    ask_neg
      .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
      .unwrap()
      .downcast_ref::<Routees>()
      .unwrap()
      .routees()
      .len(),
    0
  );

  router.tell(AdjustPoolSize::new(i32::MIN), dead_letters.clone());
  let ask_min = router.ask(GetRoutees);
  system.run_until_idle();
  assert_eq!(
    ask_min
      .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
      .unwrap()
      .downcast_ref::<Routees>()
      .unwrap()
      .routees()
      .len(),
    0
  );

  router.tell(AdjustPoolSize::new(2), dead_letters);
  let ask_grow = router.ask(GetRoutees);
  system.run_until_idle();
  assert_eq!(
    ask_grow
      .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
      .unwrap()
      .downcast_ref::<Routees>()
      .unwrap()
      .routees()
      .len(),
    2
  );
}

#[test]
fn adjust_pool_size_shrink_removes_all_matching_duplicates_and_stops_abandoned_child() {
  let mut system = new_system("ShrinkDuplicatesStopsChild");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));

  let router = system.actor_of(
    Props::new({
      let counts = Arc::clone(&counts);
      let stopped = Arc::clone(&stopped);
      move || RecordingActor { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
    })
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 2)),
  );
  let dead_letters = system.dead_letters();

  let ask_init = router.ask(GetRoutees);
  system.run_until_idle();
  let initial = ask_init
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .unwrap()
    .downcast_ref::<Routees>()
    .unwrap()
    .clone();
  assert_eq!(initial.routees().len(), 2);
  let first = initial.routees()[0].clone();
  let second = initial.routees()[1].clone();
  let first_path = match &first {
    | Routee::ActorRef(actor) => actor.path().to_string(),
    | other => panic!("expected ActorRef routee, got {other:?}"),
  };
  let second_path = match &second {
    | Routee::ActorRef(actor) => actor.path().to_string(),
    | other => panic!("expected ActorRef routee, got {other:?}"),
  };

  // [A, B] -> [A, B, A]
  router.tell(AddRoutee::new(first.clone()), dead_letters.clone());
  let ask_dup = router.ask(GetRoutees);
  system.run_until_idle();
  let duplicated = ask_dup
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .unwrap()
    .downcast_ref::<Routees>()
    .unwrap()
    .clone();
  assert_eq!(duplicated.routees(), &[first.clone(), second.clone(), first]);

  // Pekko RoutedActorCell.scala:82-89, 206-214:
  // AdjustPoolSize(-1) abandons the trailing [A], removeRoutees filters out
  // every entry equal to A leaving [B], and stopIfChild stops A.
  router.tell(AdjustPoolSize::new(-1), dead_letters.clone());
  let ask_after = router.ask(GetRoutees);
  system.run_until_idle();
  let after = ask_after
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .unwrap()
    .downcast_ref::<Routees>()
    .unwrap()
    .clone();
  assert_eq!(after.routees(), &[second]);
  let stopped_paths = stopped.lock().unwrap().clone();
  assert!(stopped_paths.contains(&first_path), "abandoned duplicate child A must stop: {stopped_paths:?}");
  assert!(!stopped_paths.contains(&second_path), "remaining child B must stay alive: {stopped_paths:?}");

  router.tell(42u32, dead_letters);
  system.run_until_idle();
  assert_eq!(counts.lock().unwrap().get(&second_path).copied(), Some(1));
}

#[test]
fn adjust_pool_size_shrink_removes_all_copies_of_single_duplicated_child_and_keeps_head_alive() {
  let mut system = new_system("ShrinkSingleDuplicatedChild");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));

  let router = system.actor_of(
    Props::new({
      let counts = Arc::clone(&counts);
      let stopped = Arc::clone(&stopped);
      move || RecordingActor { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
    })
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 1)),
  );
  let dead_letters = system.dead_letters();

  let ask_init = router.ask(GetRoutees);
  system.run_until_idle();
  let initial = ask_init
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .unwrap()
    .downcast_ref::<Routees>()
    .unwrap()
    .clone();
  assert_eq!(initial.routees().len(), 1);
  let child = initial.routees()[0].clone();
  let child_path = match &child {
    | Routee::ActorRef(actor) => actor.path().to_string(),
    | other => panic!("expected ActorRef routee, got {other:?}"),
  };

  router.tell(AddRoutee::new(child.clone()), dead_letters.clone());
  router.tell(AddRoutee::new(child), dead_letters.clone());
  let ask_dup = router.ask(GetRoutees);
  system.run_until_idle();
  assert_eq!(
    ask_dup
      .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
      .unwrap()
      .downcast_ref::<Routees>()
      .unwrap()
      .routees()
      .len(),
    3
  );

  // [A, A, A] shrunk by -1 abandons [A], removes every A leaving [], stops A,
  // and does not stop the router head itself (removeRoutees unwatches A first).
  router.tell(AdjustPoolSize::new(-1), dead_letters);
  let ask_after = router.ask(GetRoutees);
  system.run_until_idle();
  let after = ask_after
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .unwrap()
    .downcast_ref::<Routees>()
    .unwrap()
    .clone();
  assert!(after.routees().is_empty(), "all copies of A must be removed: {:?}", after.routees());
  assert!(stopped.lock().unwrap().contains(&child_path), "abandoned child A must stop");
}

#[test]
fn adjust_pool_size_shrink_removes_duplicate_external_routee_without_stopping_it() {
  let mut system = new_system("ShrinkDuplicateExternalRoutee");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));

  let external = system.actor_of(Props::new({
    let counts = Arc::clone(&counts);
    let stopped = Arc::clone(&stopped);
    move || RecordingActor { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
  }));
  let external_path = external.path().to_string();
  let external_routee = Routee::ActorRef(external);

  let router = system.actor_of(
    Props::new({
      let counts = Arc::clone(&counts);
      let stopped = Arc::clone(&stopped);
      move || RecordingActor { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
    })
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 1)),
  );
  let dead_letters = system.dead_letters();

  let ask_init = router.ask(GetRoutees);
  system.run_until_idle();
  let child = ask_init
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .unwrap()
    .downcast_ref::<Routees>()
    .unwrap()
    .routees()[0]
    .clone();

  // [A] -> [A, E, E]
  router.tell(AddRoutee::new(external_routee.clone()), dead_letters.clone());
  router.tell(AddRoutee::new(external_routee), dead_letters.clone());
  router.tell(AdjustPoolSize::new(-1), dead_letters);
  let ask_after = router.ask(GetRoutees);
  system.run_until_idle();
  let after = ask_after
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .unwrap()
    .downcast_ref::<Routees>()
    .unwrap()
    .clone();
  assert_eq!(after.routees(), &[child]);
  assert!(!stopped.lock().unwrap().contains(&external_path), "external routee must not be stopped by stopIfChild");
}

// The first routees of a top-level pool are created in the user guardian's
// turn, and take the head's first child names, as Pekko's
// `RoutedActorCell.start` draws them with `context.actorOf` (`randomName`).
// A routee the head adds later goes on after them.
#[test]
fn routee_added_to_a_top_level_pool_takes_a_name_after_the_first_routees() {
  let mut system = new_system("TopLevelPoolRouteeNames");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));

  let router = system.actor_of(
    Props::new({
      let counts = Arc::clone(&counts);
      let stopped = Arc::clone(&stopped);
      move || RecordingActor { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
    })
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 2)),
  );
  system.run_until_idle();

  router.tell(AdjustPoolSize::new(1), system.dead_letters());
  let ask = router.ask(GetRoutees);
  system.run_until_idle();
  let routees = ask
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .unwrap()
    .downcast_ref::<Routees>()
    .unwrap()
    .clone();
  let mut paths: Vec<String> = routees
    .routees()
    .iter()
    .map(|routee| match routee {
      | Routee::ActorRef(actor) => actor.path().to_string(),
      | other => panic!("a pool routee is an actor ref: {other:?}"),
    })
    .collect();
  paths.sort();
  paths.dedup();
  assert_eq!(paths.len(), 3, "each routee has its own path: {paths:?}");
}
