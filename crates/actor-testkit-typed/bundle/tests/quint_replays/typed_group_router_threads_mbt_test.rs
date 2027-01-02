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

//! Replays random walks of `typed_group_router_contract.qnt` on a group router whose actors run on
//! worker threads (#3709).
//!
//! `typed_group_router_mbt_test.rs` replays four fixed runs on an `ActorTestKit`, whose probes drive the
//! system by hand. Here the dispatchers alone start the work, so a mailbox that nobody schedules leaves
//! its message.
//!
//! The receptionist of the system only notes what it is asked, and the walk sends the listings. So the
//! router waits for its first listing as long as the walk does. What the model and the router share is
//! compared after every step: who has the last message, and how many messages were delivered and dropped.
//! The phase, the stash and the cursor are inside the router, and show in what it does next.
//!
//! The stash of the model is full with 2 messages, and that of the router with 10000
//! (`GroupRouterImpl.scala:85`). A walk is therefore left at the first message that finds the stash of
//! the model full.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  io,
  rc::Rc,
  sync::{Arc, Mutex},
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::ActorRef as ClassicActorRef,
    setup::ActorSystemSetup,
    Dropped as ClassicDropped,
  },
  event::EventClass,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::Behaviors,
  eventstream::Dropped,
  internal::actor_ref::ActorRefImpl,
  receptionist::{Listing, Receptionist, ReceptionistCommand, ReceptionistSetup, ServiceKey},
  routing::Routers,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use crate::{
  walks::{Divergence, Recorder, Walks},
  worker_system::WorkerSystem,
};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/typed_group_router_contract.qnt";
const SEED: &str = "0x134";
const SAMPLES: usize = 100;
const STEPS: usize = 9;
/// The model's `StashCapacity`.
const STASH_CAPACITY: usize = 2;
const NOBODY: i64 = -1;

/// A way to break what the walk hands to the router. Each stands for a router that breaks one rule.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
  /// The router is made without the preference for local routees.
  IgnoresPreferLocal,
  /// A listing names no instance that cannot be reached.
  SkipsUnreachableFallback,
  /// A listing says that every instance can be reached.
  RoutesUnreachableOverReachable,
  /// The router gets an empty listing before the first message.
  DropsInitialMessages,
}

/// What the router met before a step that was compared.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Case {
  MessageBeforeTheFirstListing,
  FirstListingWithRoutees,
  FirstListingWithoutRoutees,
  LocalAndRemoteRouteesWithPreference,
  OnlyRemoteRouteesWithPreference,
  OnlyUnreachableInstances,
  NoInstances,
  MessageAfterAListing,
  FullStash,
}

/// What everybody can see of the router.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  last_delivered: i64,
  delivered_count: usize,
  dropped_no_routees: usize,
  dropped_stash_full: usize,
  /// Whether the walk has gone where the router cannot follow.
  #[serde(skip)]
  left: bool,
}

impl Observed {
  fn counts(&self) -> (i64, usize, usize, usize) {
    (self.last_delivered, self.delivered_count, self.dropped_no_routees, self.dropped_stash_full)
  }
}

impl PartialEq for Observed {
  fn eq(&self, other: &Self) -> bool {
    self.left || other.left || self.counts() == other.counts()
  }
}

const NOTHING_SENT: Observed =
  Observed { last_delivered: NOBODY, delivered_count: 0, dropped_no_routees: 0, dropped_stash_full: 0, left: false };

/// Who has a message, which is its number.
#[derive(Clone, Copy, Debug)]
enum Fate {
  Delivered(i64),
  NoRoutees,
  StashFull,
}

type Fates = Arc<Mutex<Vec<(usize, Fate)>>>;

fn note(fates: &Fates, message: usize, fate: Fate) {
  fates.lock().expect("the fates").push((message, fate));
}

/// A local routee with an address of another system, so that one system has a remote routee.
struct RemoteAddressRef {
  delegate: ActorRef<usize>,
  path: ActorPath,
}

impl RemoteAddressRef {
  fn wrap(delegate: ActorRef<usize>, name: &str) -> ActorRef<usize> {
    let address = Address::with_host_port("pekko", "Remote", "10.0.0.2", 25520);
    let path = RootActorPath::new(address).with_child("user").with_child(name);
    ActorRef::new(Arc::new(Self { delegate, path }))
  }
}

impl ActorRefImpl<usize> for RemoteAddressRef {
  fn tell(&self, message: usize) {
    self.delegate.tell(message);
  }

  fn path(&self) -> &ActorPath {
    &self.path
  }

  fn uid(&self) -> i32 {
    self.delegate.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    self.delegate.classic_ref()
  }
}

/// One walk: a group router and its three routees on a system of their own.
struct Scene {
  system: WorkerSystem<()>,
  key: ServiceKey<usize>,
  router: ActorRef<usize>,
  routees: [ActorRef<usize>; 3],
  fates: Fates,
  fault: Option<Fault>,
  sent: usize,
}

impl Scene {
  fn start(prefer_local: bool, fault: Option<Fault>) -> Result<Self> {
    let asked = Arc::<Mutex<Vec<ReceptionistCommand>>>::default();
    let heard = Arc::clone(&asked);
    let setup = ActorSystemSetup::empty().with_setup(ReceptionistSetup::new(move |system| {
      let heard = Arc::clone(&heard);
      let behavior = Behaviors::receive_message(move |command| {
        heard.lock().expect("the commands").push(command);
        Behaviors::same()
      });
      let silent = system.system_actor_of(behavior, "silentReceptionist").expect("the receptionist starts");
      Ok(Receptionist::new(silent))
    }));
    let system = WorkerSystem::start_with("TypedGroupRouterThreads", setup, |_| Behaviors::empty());

    let fates = Fates::default();
    let routees = [0, 1, 2].map(|id| {
      let fates = Arc::clone(&fates);
      let behavior = Behaviors::receive_message(move |message: usize| {
        note(&fates, message, Fate::Delivered(id));
        Behaviors::same()
      });
      let name = format!("routee-{id}");
      let routee = system.system().system_actor_of(behavior, &name).expect("a routee starts");
      if id == 2 {
        RemoteAddressRef::wrap(routee, &name)
      } else {
        routee
      }
    });
    let classic = system.system().classic();
    let dropped = Arc::clone(&fates);
    let listener = classic.downgrade().function_ref("dropped", move |_, message| {
      let letter = message.downcast_ref::<ClassicDropped>().expect("the topic of the listener");
      let letter = Dropped::from_classic(letter.clone());
      let number = letter.with_message(|number: &usize| *number).expect("only the messages of the walk are dropped");
      let fate = match letter.reason() {
        | reason if reason.starts_with("No routees in group router for [") => Fate::NoRoutees,
        | reason if reason.starts_with("Stash is full in group router for [") => Fate::StashFull,
        | reason => panic!("no reason of a group router: {reason}"),
      };
      note(&dropped, number, fate);
    });
    assert!(classic.event_stream().subscribe(Some(listener), EventClass::of::<ClassicDropped>()));

    let key = ServiceKey::<usize>::new("group-router-threads");
    let prefer_local = prefer_local && fault != Some(Fault::IgnoresPreferLocal);
    let group = Routers::group(key.clone()).with_round_robin_routing_prefer_local(prefer_local);
    let router = system.system().system_actor_of(group.into(), "router").expect("the router starts");
    system.wait_for_rest()?;
    let subscription = Receptionist::subscribe(&key, router.unsafe_upcast());
    assert_eq!(*asked.lock().expect("the commands"), [subscription], "the router asks for the listings of its key");

    let scene = Self { system, key, router, routees, fates, fault, sent: 0 };
    if fault == Some(Fault::DropsInitialMessages) {
      scene.list(&BTreeSet::new(), &BTreeSet::new());
      scene.system.wait_for_rest()?;
    }
    Ok(scene)
  }

  fn send(&mut self) {
    self.sent += 1;
    self.router.tell(self.sent);
  }

  fn list(&self, reachable: &BTreeSet<usize>, all: &BTreeSet<usize>) {
    let routees = |ids: &BTreeSet<usize>| ids.iter().map(|id| self.routees[*id].clone()).collect::<Vec<_>>();
    let (reachable, all) = match self.fault {
      | Some(Fault::SkipsUnreachableFallback) => (routees(reachable), routees(reachable)),
      | Some(Fault::RoutesUnreachableOverReachable) => (routees(&(reachable | all)), routees(all)),
      | _ => (routees(reachable), routees(all)),
    };
    self.router.unsafe_upcast::<Listing>().tell(Listing::with_reachability(&self.key, reachable, all, true));
  }

  /// Waits until the workers rest, and adds what became of the messages to `before`.
  fn observe(&self, before: Observed) -> Result<Observed> {
    self.system.wait_for_rest()?;
    let mut fates: Vec<_> = self.fates.lock().expect("the fates").drain(..).collect();
    // The routees run side by side, so the number of a message tells which one the router sent last.
    fates.sort_by_key(|(message, _)| *message);
    let mut now = Observed { last_delivered: NOBODY, ..before };
    for (_, fate) in fates {
      now.last_delivered = NOBODY;
      match fate {
        | Fate::Delivered(routee) => {
          now.last_delivered = routee;
          now.delivered_count += 1;
        },
        | Fate::NoRoutees => now.dropped_no_routees += 1,
        | Fate::StashFull => now.dropped_stash_full += 1,
      }
    }
    Ok(now)
  }
}

struct Routing {
  fault: Option<Fault>,
  scene: Option<Scene>,
  prefer_local: bool,
  /// The messages that wait for the first listing, until it is there.
  waiting: Option<usize>,
  last: Observed,
  cases: Rc<RefCell<BTreeSet<Case>>>,
}

/// The value a step picked for `name`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl Routing {
  fn scene(&mut self) -> &mut Scene {
    self.scene.as_mut().expect("a walk starts with `init`")
  }

  fn observe(&mut self) -> Result {
    let last = self.last;
    self.last = self.scene().observe(last)?;
    Ok(())
  }

  fn send(&mut self) -> Case {
    match self.waiting {
      | Some(STASH_CAPACITY) => {
        self.last.left = true;
        return Case::FullStash;
      },
      | Some(waiting) => self.waiting = Some(waiting + 1),
      | None => {},
    }
    self.scene().send();
    if self.waiting.is_some() {
      Case::MessageBeforeTheFirstListing
    } else {
      Case::MessageAfterAListing
    }
  }

  fn list(&mut self, reachable: &BTreeSet<usize>, all: &BTreeSet<usize>) -> Case {
    self.scene().list(reachable, all);
    let is_first = self.waiting.take().is_some();
    let [has_local, has_remote] = [reachable.iter().any(|id| *id < 2), reachable.contains(&2)];
    match (is_first, has_local, has_remote) {
      | (true, false, false) => Case::FirstListingWithoutRoutees,
      | (true, ..) => Case::FirstListingWithRoutees,
      | (false, false, false) if all.is_empty() => Case::NoInstances,
      | (false, false, false) => Case::OnlyUnreachableInstances,
      | (false, true, true) if self.prefer_local => Case::LocalAndRemoteRouteesWithPreference,
      | (false, false, true) if self.prefer_local => Case::OnlyRemoteRouteesWithPreference,
      | (false, ..) => Case::MessageAfterAListing,
    }
  }
}

impl ReplayDriver for Routing {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action == "init" {
      self.prefer_local = pick(step, "prefer")?;
      // The system of the last walk ends before the next one starts.
      self.scene = None;
      self.scene = Some(Scene::start(self.prefer_local, self.fault)?);
      (self.waiting, self.last) = (Some(0), NOTHING_SENT);
      return Ok(());
    }
    if self.last.left {
      return Ok(());
    }
    let case = match action {
      | "send" => self.send(),
      | "randomListing" => self.list(&pick(step, "reachable")?, &pick(step, "allInstances")?),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    };
    self.cases.borrow_mut().insert(case);
    self.observe()
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(self.last)
  }
}

impl Driver for Routing {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Routing> for Observed {
  fn from_driver(driver: &Routing) -> Result<Self> {
    driver.observe_state()
  }
}

/// Replays the walks on a router with `fault`. Returns them and the cases that they met.
fn replay(fault: Option<Fault>, mode: ReplayMode) -> (Walks, BTreeSet<Case>) {
  let cases = Rc::<RefCell<BTreeSet<Case>>>::default();
  let routing =
    Routing { fault, scene: None, prefer_local: false, waiting: None, last: NOTHING_SENT, cases: Rc::clone(&cases) };
  let (recorder, walks) = Recorder::over(routing);
  let config = Config {
    test_name: format!("typed_group_router_threads {fault:?}"),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: Some("typed_group_router".to_owned()),
      init: None,
      step: None,
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let walks = walks.finish(if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  });
  (walks, cases.take())
}

fn assert_follows_the_model(mode: ReplayMode) {
  let (walks, cases) = replay(None, mode);
  assert!(walks.divergences.is_empty(), "the router leaves the model: {:?}", walks.differences);
  assert_eq!(walks.actions, ["init", "randomListing", "send"].map(str::to_owned).into(), "every action is taken");
  let every_case = [
    Case::MessageBeforeTheFirstListing,
    Case::FirstListingWithRoutees,
    Case::FirstListingWithoutRoutees,
    Case::LocalAndRemoteRouteesWithPreference,
    Case::OnlyRemoteRouteesWithPreference,
    Case::OnlyUnreachableInstances,
    Case::NoInstances,
    Case::MessageAfterAListing,
    Case::FullStash,
  ];
  assert_eq!(cases, every_case.into(), "the walks meet every case");
}

/// The actions at which a router leaves the model, each with the fields that differ then.
type Left<'a> = &'a [(&'a str, &'a [&'a str])];

/// Each broken router leaves the model where its rule decides, and differs only in what the rule
/// decides. A first listing shows it with the messages that waited for the listing, and when none
/// waited, the next message does. To the router that got an empty listing before, the first listing of
/// the walk is a later one, so it also falls back to instances that cannot be reached.
fn assert_rejects_each_fault(mode: ReplayMode) {
  const WHO: &[&str] = &["lastDelivered"];
  const WHETHER: &[&str] = &["deliveredCount", "droppedNoRoutees", "lastDelivered"];
  let expected: [(Fault, Left<'_>); 4] = [
    (Fault::IgnoresPreferLocal, &[("randomListing", WHO), ("send", WHO)]),
    (Fault::SkipsUnreachableFallback, &[("send", WHETHER)]),
    (
      Fault::RoutesUnreachableOverReachable,
      &[("randomListing", WHO), ("randomListing", WHETHER), ("send", WHO), ("send", WHETHER)],
    ),
    (Fault::DropsInitialMessages, &[("send", &["droppedNoRoutees"]), ("send", WHETHER)]),
  ];
  for (fault, expected) in expected {
    let expected: BTreeSet<Divergence> = expected
      .iter()
      .map(|(action, fields)| ((*action).to_owned(), fields.iter().map(|field| (*field).to_owned()).collect()))
      .collect();
    let (walks, _) = replay(Some(fault), mode);
    assert_eq!(walks.divergences, expected, "{fault:?}: {:?}", walks.differences);
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("FRAKTOR_MBT_MODE names a mode")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_group_router_on_threads_matches_quint_spec() {
  assert_follows_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_group_router_on_threads_rejects_each_fault() {
  assert_rejects_each_fault(mode_of_the_run());
}

#[test]
fn typed_group_router_on_threads_matches_cached_walks() {
  assert_follows_the_model(ReplayMode::Cache);
}

#[test]
fn typed_group_router_on_threads_rejects_each_fault_in_cached_walks() {
  assert_rejects_each_fault(ReplayMode::Cache);
}
