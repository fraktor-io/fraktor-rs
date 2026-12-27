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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::dead_letter::SuppressedDeadLetter;
use fraktor_actor_kernel::kernel::actor::deploy::GroupKind;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::actor::UnhandledMessage;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::GroupRouterConfig;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::{
  management::AddRoutee, management::AdjustPoolSize, management::GetRoutees, management::RemoveRoutee,
  management::Routees, Routee,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::Clock;
fn new_system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

const TICK: Duration = Duration::from_millis(10);

/// The delay of `RoutedActorCell.stopIfChild` before a removed child's
/// `PoisonPill` (`routing/RoutedActorCell.scala:108`).
const ROUTEE_STOP_DELAY: Duration = Duration::from_millis(100);

struct ManualClock {
  nanos: AtomicU64,
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::Acquire))
  }
}

/// A system whose scheduler runs on a clock only the test moves.
fn new_manual_clock_system(name: &str) -> (ActorSystem, Arc<ManualClock>) {
  let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(64));
  let clock = Arc::new(ManualClock { nanos: AtomicU64::new(0) });
  let system = ActorSystem::with_setup(
    name,
    Arc::new(ChannelBoundary::new()),
    (setup).with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>)),
  );
  (system, clock)
}

/// Moves the manual clock on by `total`, firing the scheduler's due work and
/// delivering what it sends. Work scheduled between two ticks fires up to one
/// tick after its delay, as on Pekko's tick wheel.
fn advance(system: &mut ActorSystem, clock: &ManualClock, total: Duration) {
  let mut remaining = total;
  system.run_until_idle();
  while !remaining.is_zero() {
    let delta = remaining.min(TICK);
    clock.nanos.fetch_add(delta.as_nanos() as u64, Ordering::AcqRel);
    remaining -= delta;
    while matches!(system.advance_scheduler_tick(), TickOutcome::Advanced) {}
    system.run_until_idle();
  }
}

fn routees_of(system: &mut ActorSystem, router: &ActorRef) -> Vec<Routee> {
  let ask = router.ask(GetRoutees);
  system.run_until_idle();
  ask
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .unwrap()
    .downcast_ref::<Routees>()
    .unwrap()
    .routees()
    .to_vec()
}

fn recording_pool(
  counts: &Arc<Mutex<BTreeMap<String, usize>>>,
  stopped: &Arc<Mutex<Vec<String>>>,
  routees: usize,
) -> Props {
  Props::new({
    let counts = Arc::clone(counts);
    let stopped = Arc::clone(stopped);
    move || RecordingActor { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
  })
  .with_router(RouterConfig::new(PoolKind::RoundRobin, routees))
}

fn path_of(routee: &Routee) -> String {
  match routee {
    | Routee::ActorRef(actor) => actor.path().to_string(),
    | other => panic!("a pool routee is an actor ref: {other:?}"),
  }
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
    context.watch(&self.target)?;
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

struct SuppressedPoisonPillCollector {
  count: Arc<Mutex<usize>>,
}

impl Actor for SuppressedPoisonPillCollector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<SuppressedDeadLetter>().is_some_and(|letter| letter.message().is::<PoisonPill>()) {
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
  let (mut system, clock) = new_manual_clock_system("RemoveChildVsExternal");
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

  let router = system.actor_of(recording_pool(&counts, &stopped, 2));
  let dead_letters = system.dead_letters();

  let ext_routee = Routee::ActorRef(external);
  router.tell(AddRoutee::new(ext_routee.clone()), dead_letters.clone());
  router.tell(AddRoutee::new(ext_routee.clone()), dead_letters.clone());
  // AddRoutee appends without deduplication: 2 children + 2 duplicates of external = 4.
  assert_eq!(routees_of(&mut system, &router).len(), 4);

  // RemoveRoutee removes all matching entries and does NOT stop external ActorRef.
  router.tell(RemoveRoutee::new(ext_routee), dead_letters.clone());
  let remaining = routees_of(&mut system, &router);
  assert_eq!(remaining.len(), 2);
  advance(&mut system, &clock, ROUTEE_STOP_DELAY);
  assert!(stopped.lock().unwrap().is_empty(), "external routee must not be stopped");

  // Removing a pool child routee stops that child once its delayed PoisonPill arrives.
  let first_child = remaining[0].clone();
  router.tell(RemoveRoutee::new(first_child.clone()), dead_letters);
  advance(&mut system, &clock, ROUTEE_STOP_DELAY + TICK);
  assert_eq!(*stopped.lock().unwrap(), vec![path_of(&first_child)]);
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

// `effectiveChange = max(1, currentSize + change) - currentSize`
// (`routing/RoutedActorCell.scala:208`): an empty pool gains one routee even
// for a zero or negative change, and a shrink stops at one routee (#145).
#[test]
fn empty_pool_gains_one_routee_for_zero_and_negative_adjust_pool_size() {
  let mut system = new_system("EmptyPoolAdjustZeroNeg");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));
  let dead_letters = system.dead_letters();

  let zero = system.actor_of(recording_pool(&counts, &stopped, 0));
  assert_eq!(routees_of(&mut system, &zero).len(), 0);
  zero.tell(AdjustPoolSize::new(0), dead_letters.clone());
  assert_eq!(routees_of(&mut system, &zero).len(), 1);

  let negative = system.actor_of(recording_pool(&counts, &stopped, 0));
  negative.tell(AdjustPoolSize::new(-1), dead_letters.clone());
  assert_eq!(routees_of(&mut system, &negative).len(), 1);

  let minimum = system.actor_of(recording_pool(&counts, &stopped, 0));
  minimum.tell(AdjustPoolSize::new(i32::MIN), dead_letters.clone());
  assert_eq!(routees_of(&mut system, &minimum).len(), 1);
  minimum.tell(AdjustPoolSize::new(i32::MIN), dead_letters.clone());
  assert_eq!(routees_of(&mut system, &minimum).len(), 1);

  minimum.tell(AdjustPoolSize::new(2), dead_letters);
  assert_eq!(routees_of(&mut system, &minimum).len(), 3);
  assert!(stopped.lock().unwrap().is_empty(), "no routee is abandoned");
}

// `removeRoutees` drops every routee equal to an abandoned one
// (`routing/RoutedActorCell.scala:82-89`), and `stopIfChild` stops each
// abandoned child.
#[test]
fn adjust_pool_size_shrink_removes_every_copy_of_an_abandoned_routee() {
  let (mut system, clock) = new_manual_clock_system("ShrinkDuplicates");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));
  let router = system.actor_of(recording_pool(&counts, &stopped, 2));
  let dead_letters = system.dead_letters();

  let initial = routees_of(&mut system, &router);
  let (a, b) = (initial[0].clone(), initial[1].clone());
  router.tell(AddRoutee::new(a.clone()), dead_letters.clone());
  assert_eq!(routees_of(&mut system, &router), vec![a.clone(), b.clone(), a.clone()]);

  router.tell(AdjustPoolSize::new(-1), dead_letters.clone());
  assert_eq!(routees_of(&mut system, &router), vec![b.clone()]);

  advance(&mut system, &clock, ROUTEE_STOP_DELAY + TICK);
  assert_eq!(*stopped.lock().unwrap(), vec![path_of(&a)]);

  router.tell(42u32, dead_letters);
  system.run_until_idle();
  assert_eq!(*counts.lock().unwrap(), BTreeMap::from([(path_of(&b), 1)]));
}

#[test]
fn adjust_pool_size_shrink_removes_all_copies_of_single_duplicated_child_and_keeps_head_alive() {
  let (mut system, clock) = new_manual_clock_system("ShrinkSingleDuplicatedChild");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));
  let router = system.actor_of(recording_pool(&counts, &stopped, 1));
  let dead_letters = system.dead_letters();

  let initial = routees_of(&mut system, &router);
  assert_eq!(initial.len(), 1);
  let child = initial[0].clone();
  let child_path = path_of(&child);

  router.tell(AddRoutee::new(child.clone()), dead_letters.clone());
  router.tell(AddRoutee::new(child), dead_letters.clone());
  assert_eq!(routees_of(&mut system, &router).len(), 3);

  // [A, A, A] shrunk by -1 abandons [A], removes every A leaving [], stops A
  // after the grace period, and does not stop the router head itself.
  router.tell(AdjustPoolSize::new(-1), dead_letters);
  assert!(routees_of(&mut system, &router).is_empty(), "all copies of A must be removed");
  advance(&mut system, &clock, ROUTEE_STOP_DELAY + TICK);
  assert!(stopped.lock().unwrap().contains(&child_path), "abandoned child A must stop");
}

#[test]
fn adjust_pool_size_shrink_removes_duplicate_external_routee_without_stopping_it() {
  let (mut system, clock) = new_manual_clock_system("ShrinkDuplicateExternalRoutee");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));

  let external = system.actor_of(Props::new({
    let counts = Arc::clone(&counts);
    let stopped = Arc::clone(&stopped);
    move || RecordingActor { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
  }));
  let external_path = external.path().to_string();
  let external_routee = Routee::ActorRef(external);

  let router = system.actor_of(recording_pool(&counts, &stopped, 1));
  let dead_letters = system.dead_letters();

  let child = routees_of(&mut system, &router)[0].clone();

  // [A] -> [A, E, E]
  router.tell(AddRoutee::new(external_routee.clone()), dead_letters.clone());
  router.tell(AddRoutee::new(external_routee), dead_letters.clone());
  router.tell(AdjustPoolSize::new(-1), dead_letters);
  assert_eq!(routees_of(&mut system, &router), vec![child]);
  advance(&mut system, &clock, ROUTEE_STOP_DELAY + TICK);
  assert!(!stopped.lock().unwrap().contains(&external_path), "external routee must not be stopped by stopIfChild");
}

// `stopIfChild` schedules the `PoisonPill` of a removed child 100 ms later,
// so a message sent to it before the removal, or meanwhile, reaches it first
// (`routing/RoutedActorCell.scala:101-108`, #147).
#[test]
fn removed_child_keeps_receiving_until_its_delayed_poison_pill() {
  let (mut system, clock) = new_manual_clock_system("GraceBeforePoison");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));
  let router = system.actor_of(recording_pool(&counts, &stopped, 3));
  let dead_letters = system.dead_letters();

  let initial = routees_of(&mut system, &router);
  let (shrunk, removed) = (initial[2].clone(), initial[0].clone());
  for routee in [&shrunk, &removed] {
    routee.send(Message::new(7u32), dead_letters.clone());
  }
  router.tell(AdjustPoolSize::new(-1), dead_letters.clone());
  router.tell(RemoveRoutee::new(removed.clone()), dead_letters.clone());
  assert_eq!(routees_of(&mut system, &router), vec![initial[1].clone()]);

  for routee in [&shrunk, &removed] {
    routee.send(Message::new(7u32), dead_letters.clone());
  }
  advance(&mut system, &clock, ROUTEE_STOP_DELAY - TICK);
  assert!(stopped.lock().unwrap().is_empty(), "the PoisonPill waits for the delay");
  for routee in [&shrunk, &removed] {
    routee.send(Message::new(7u32), dead_letters.clone());
  }
  system.run_until_idle();
  assert_eq!(*counts.lock().unwrap(), BTreeMap::from([(path_of(&shrunk), 3), (path_of(&removed), 3)]));

  advance(&mut system, &clock, TICK * 2);
  let mut stopped_paths = stopped.lock().unwrap().clone();
  stopped_paths.sort();
  let mut expected = vec![path_of(&shrunk), path_of(&removed)];
  expected.sort();
  assert_eq!(stopped_paths, expected);
}

// The `PoisonPill` that `stopIfChild` scheduled is not cancelled: one that
// reaches a child already stopped, by an earlier copy of the pill or with
// its router, stops nothing twice and is a suppressed dead letter, as
// `PoisonPill` is a `DeadLetterSuppression` (`actor/Actor.scala:47`).
#[test]
fn delayed_poison_pill_reaching_a_stopped_child_is_a_suppressed_dead_letter() {
  let (mut system, clock) = new_manual_clock_system("LatePoison");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));
  let dead_letter_count = Arc::new(Mutex::new(0usize));
  let collector = system.actor_of(Props::new({
    let dead_letter_count = Arc::clone(&dead_letter_count);
    move || SuppressedPoisonPillCollector { count: Arc::clone(&dead_letter_count) }
  }));
  assert!(system.event_stream().subscribe(Some(collector), EventClass::of::<SuppressedDeadLetter>()));
  let router = system.actor_of(recording_pool(&counts, &stopped, 3));
  let dead_letters = system.dead_letters();

  let initial = routees_of(&mut system, &router);
  let (first, second, third) = (initial[0].clone(), initial[1].clone(), initial[2].clone());
  router.tell(AddRoutee::new(third.clone()), dead_letters.clone());
  router.tell(AdjustPoolSize::new(-2), dead_letters.clone());
  assert_eq!(routees_of(&mut system, &router), vec![first.clone(), second.clone()]);
  let before = *dead_letter_count.lock().unwrap();
  advance(&mut system, &clock, ROUTEE_STOP_DELAY + TICK);
  assert_eq!(*stopped.lock().unwrap(), vec![path_of(&third)]);
  assert_eq!(*dead_letter_count.lock().unwrap() - before, 1, "the second pill for the same child");

  router.tell(RemoveRoutee::new(first.clone()), dead_letters.clone());
  router.tell(PoisonPill, dead_letters);
  system.run_until_idle();
  let mut with_router = stopped.lock().unwrap().clone();
  with_router.sort();
  let mut expected = vec![path_of(&first), path_of(&second), path_of(&third)];
  expected.sort();
  assert_eq!(with_router, expected, "the children stop with their router");
  let before = *dead_letter_count.lock().unwrap();
  advance(&mut system, &clock, ROUTEE_STOP_DELAY + TICK);
  assert_eq!(stopped.lock().unwrap().len(), 3, "no child stops twice");
  assert_eq!(*dead_letter_count.lock().unwrap() - before, 1, "the pill for the removed child");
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
