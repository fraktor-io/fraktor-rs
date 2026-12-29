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

//! Replays `balancing_pool_mailbox_contract.qnt` against two balancing pools that their parents
//! create from the deployment, on real thread pools.

use std::{
  error::Error,
  iter, result,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, OnceLock,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::WeakActorSystem,
    deploy::{Deployer, DeploymentSection, DeploymentValue, NumberOfInstances, RouterSelection},
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue},
  message::{Envelope, Message},
  routing::{
    management::{AdjustPoolSize, GetRoutees, Routees},
    router_config::FromConfig,
  },
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayMode};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Result,
};
use serde::Deserialize;

use crate::{
  activity::Activity,
  cast::{House, Pool as Threads},
  replay::{assert_each_is_caught, Broken, Observation, Outcome, Pending, Picks, Replay, SharedLog, Stage, Walks},
};

const DOUBLING: &str = "doubling-mailbox";
const SINGLE_CONSUMER: &str = "single-consumer-mailbox";
const PARENTS: [&str; 2] = ["first", "second"];

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Key {
  First,
  Second,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Mailbox {
  NotGiven,
  ExplicitNull,
  Doubling,
  SingleConsumer,
  Unknown,
  ListValue,
  ObjectValue,
}

impl Mailbox {
  fn value(self) -> Option<DeploymentValue> {
    match self {
      | Self::NotGiven => None,
      | Self::ExplicitNull => Some(DeploymentValue::Null),
      | Self::Doubling => Some(DOUBLING.into()),
      | Self::SingleConsumer => Some(SINGLE_CONSUMER.into()),
      | Self::Unknown => Some("a-mailbox-that-nobody-configured".into()),
      | Self::ListValue => Some(DeploymentValue::List(vec![DOUBLING.into()])),
      | Self::ObjectValue => Some(DeploymentValue::Object([("name".into(), DOUBLING.into())].into())),
    }
  }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Spelling {
  Unquoted,
  QuotedSection,
  OneQuotedKey,
}

impl Spelling {
  const fn path(self) -> &'static str {
    match self {
      | Self::Unquoted => "pool-dispatcher.mailbox",
      | Self::QuotedSection => r#""pool-dispatcher".mailbox"#,
      | Self::OneQuotedKey => r#""pool-dispatcher.mailbox""#,
    }
  }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Place {
  Exact,
  Dotted,
  Wildcard,
}

impl Place {
  /// The name of the pool that the deployment is for.
  const fn pool(self) -> &'static str {
    match self {
      | Self::Exact | Self::Wildcard => "pool",
      | Self::Dotted => "dotted.pool",
    }
  }
}

#[derive(Clone, Copy, Deserialize)]
struct Section {
  mailbox: Mailbox,
  spelling: Spelling,
  place: Place,
  instances: i32,
}

impl Section {
  /// The deployment of the pool that `parent` creates.
  fn deployment(self, parent: &str) -> (String, DeploymentSection) {
    let path = match self.place {
      | Place::Exact | Place::Dotted => format!("/{parent}/{}", self.place.pool()),
      | Place::Wildcard => format!("/{parent}/*"),
    };
    let mailbox = self.mailbox.value().map(|value| (String::from(self.spelling.path()), value));
    let section = DeploymentSection {
      router: RouterSelection::BalancingPool.into(),
      nr_of_instances: NumberOfInstances::Value(self.instances).into(),
      pool_dispatcher_given: true,
      settings: mailbox.into_iter().collect(),
      ..DeploymentSection::empty()
    };
    (path, section)
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum Reason {
  NotConfigured,
  Incompatible,
  WrongType,
}

impl Reason {
  /// Reads the reason that a parent got with the refusal of its pool.
  fn of(refusal: &(dyn Error + 'static)) -> Self {
    let chain: Vec<String> = iter::successors(Some(refusal), |error: &&(dyn Error + 'static)| (*error).source())
      .map(ToString::to_string)
      .collect();
    let says = |text: &str| chain.iter().any(|error| error.contains(text));
    match (
      says("Mailbox Type [a-mailbox-that-nobody-configured] not configured"),
      says("MultipleConsumer"),
      says("wrong type for pool-dispatcher.mailbox"),
    ) {
      | (true, false, false) => Self::NotConfigured,
      | (false, true, false) => Self::Incompatible,
      | (false, false, true) => Self::WrongType,
      | _ => panic!("the pool is refused for another reason: {chain:?}"),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
struct Running {
  routees: usize,
}

/// What became of a pool. The model also knows which queue its routees share. Here only the count of
/// the queues and the answers show it.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Pool {
  Absent,
  Refused(Reason),
  Running(Running),
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub(crate) struct Pools {
  first: Pool,
  second: Pool,
  queues: usize,
  answers: usize,
}

#[derive(Deserialize)]
pub(crate) struct Model {
  state: Pools,
}

impl Observation for Pools {
  type Model = Model;

  /// The stage waits for the rest of the system after each step, so nothing else may show up.
  fn of_spec(Model { state }: Model) -> (Self, Vec<Pending>) {
    (state, Vec::new())
  }

  fn differences(&self, other: &Self) -> Vec<&'static str> {
    [
      ("pool", self.first == other.first && self.second == other.second),
      ("queues", self.queues == other.queues),
      ("answers", self.answers == other.answers),
    ]
    .into_iter()
    .filter_map(|(part, agrees)| (!agrees).then_some(part))
    .collect()
  }
}

/// The message that a routee answers.
struct Question;

/// Makes the queues of the mailbox `Doubling`, and counts them.
struct Doubling {
  queues: Arc<AtomicUsize>,
  nobody: Arc<OnceLock<ActorRef>>,
}

impl MessageQueueFactory for Doubling {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    self.queues.fetch_add(1, Ordering::SeqCst);
    Arc::new(DoublingQueue { queue: UnboundedQueue::new(locks), nobody: Arc::clone(&self.nobody) })
  }
}

/// Takes one more question with each message, as an envelope cannot be copied.
struct DoublingQueue {
  queue: UnboundedQueue,
  nobody: Arc<OnceLock<ActorRef>>,
}

impl MessageQueue for DoublingQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    self.queue.enqueue_classified(envelope)?;
    let nobody = self.nobody.get().expect("the system is open");
    self.queue.enqueue(Envelope::new(nobody.clone(), Message::new(Question), nobody.no_sender()))
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.queue.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.queue.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.queue.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.queue.drain()
  }
}

struct Routee(Arc<AtomicUsize>);

impl Actor for Routee {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.is::<Question>() {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
  }
}

/// Asks a parent to create its pool under this name.
struct CreatePool(&'static str);

type Created = Arc<Mutex<Option<result::Result<ActorRef, Reason>>>>;

struct Parent {
  answers: Arc<AtomicUsize>,
  created: Created,
}

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(CreatePool(name)) = message.downcast_ref() {
      let answers = Arc::clone(&self.answers);
      let routee = Props::new(move || Routee(Arc::clone(&answers)));
      let created = context.actor_of(routee.with_from_config(FromConfig::default()), name);
      *self.created.lock().expect("no test thread panics here") = Some(created.map_err(|refusal| Reason::of(&refusal)));
    }
    Ok(())
  }
}

struct Scene {
  parents: [ActorRef; 2],
  names: [&'static str; 2],
  created: Created,
  pools: [Option<ActorRef>; 2],
  queues: Arc<AtomicUsize>,
  answers: Arc<AtomicUsize>,
  house: House,
}

impl Scene {
  fn open(sections: Option<[Section; 2]>) -> Result<Self> {
    let (queues, nobody) = (Arc::<AtomicUsize>::default(), Arc::<OnceLock<ActorRef>>::default());
    let doubling = Doubling { queues: Arc::clone(&queues), nobody: Arc::clone(&nobody) };
    let mut settings = DispatchSettings::new();
    settings.set_mailbox_kind(DOUBLING, MailboxKind::Custom(Arc::new(doubling), MailboxSemantics::Unbounded));
    settings.set_mailbox_kind(SINGLE_CONSUMER, MailboxKind::SingleConsumerOnlyUnboundedMailbox);
    let names = sections.map_or([Place::Exact.pool(); 2], |sections| sections.map(|section| section.place.pool()));
    let deployments = sections.into_iter().flatten().zip(PARENTS).map(|(section, parent)| section.deployment(parent));
    let setup =
      ActorSystemSetup::empty().with_setup(Deployer::from_sections(deployments).expect("the deployments are valid"));
    let activity = Arc::<Activity>::default();
    let mut house = House::open_with(setup, Threads::ThreadPool.dispatchers(&activity), settings, activity);
    assert!(nobody.set(house.system.dead_letters()).is_ok(), "a scene has one system");
    let (answers, created) = (Arc::<AtomicUsize>::default(), Created::default());
    let parents = PARENTS.map(|name| {
      let (answers, created) = (Arc::clone(&answers), Arc::clone(&created));
      let parent = Props::new(move || Parent { answers: Arc::clone(&answers), created: Arc::clone(&created) });
      house.system.actor_of_named(parent, name).expect("the parent starts")
    });
    house.await_rest()?;
    Ok(Self { parents, names, created, pools: [None, None], queues, answers, house })
  }
}

fn routees(pool: &ActorRef) -> usize {
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(60));
  let answer = pool.ask(GetRoutees).try_await_result(limit).expect("the pool answers");
  answer.downcast_ref::<Routees>().expect("a pool tells its routees").routees().len()
}

#[derive(Default)]
struct TwoPools {
  scene: Option<Scene>,
  seen: Option<Pools>,
}

impl TwoPools {
  fn scene(&mut self) -> &mut Scene {
    self.scene.as_mut().expect("a walk starts with `init`")
  }

  fn seen(&mut self) -> &mut Pools {
    self.seen.as_mut().expect("a walk starts with `init`")
  }

  fn open(&mut self, sections: Option<[Section; 2]>) -> Result<()> {
    self.scene = Some(Scene::open(sections)?);
    self.seen = Some(Pools { first: Pool::Absent, second: Pool::Absent, queues: 0, answers: 0 });
    Ok(())
  }

  /// Lets the parent of the pool create it.
  fn create(&mut self, key: Key) -> Result<Pool> {
    let scene = self.scene();
    let parent = &scene.parents[key as usize];
    parent.tell(CreatePool(scene.names[key as usize]), parent.no_sender());
    scene.house.await_rest()?;
    let created = scene.created.lock().expect("no test thread panics here").take().expect("the parent has tried");
    Ok(match created {
      | Ok(pool) => {
        let running = Running { routees: routees(&pool) };
        scene.pools[key as usize] = Some(pool);
        Pool::Running(running)
      },
      | Err(reason) => Pool::Refused(reason),
    })
  }

  /// Tells the pool `message` and returns the number of its routees afterwards.
  fn tell<M: Send + Sync + 'static>(&mut self, key: Key, message: M) -> Result<Pool> {
    let scene = self.scene();
    let pool = scene.pools[key as usize].clone().expect("the pool runs");
    pool.tell(message, pool.no_sender());
    scene.house.await_rest()?;
    Ok(Pool::Running(Running { routees: routees(&pool) }))
  }
}

impl Stage for TwoPools {
  type Observation = Pools;

  /// The first step of a walk opens the system that the walk is about.
  fn start(&mut self) -> Result<()> {
    self.open(None)
  }

  fn perform(&mut self, action: &str, picks: Picks<'_>) -> Result<()> {
    self.scene().answers.store(0, Ordering::SeqCst);
    let (key, pool) = match action {
      | "boot" => return self.open(Some([picks.value("first"), picks.value("second")])),
      | "rest" => return Ok(()),
      | "ask" => (picks.value("key"), self.tell(picks.value("key"), Question)?),
      | "grow" => (picks.value("key"), self.tell(picks.value("key"), AdjustPoolSize::new(1))?),
      | "create"
      | "mutantMailboxIsIgnored"
      | "mutantQueuePerRoutee"
      | "mutantWildcardNamesTheMailbox"
      | "mutantSingleConsumerIsShared"
      | "mutantUnknownCountsAsNone"
      | "mutantWrongTypeCountsAsNone"
      | "mutantQuotedPathIsAbsent"
      | "mutantQuotedDotSeparates"
      | "mutantDottedNameFindsItsSection" => (picks.value("key"), self.create(picks.value("key"))?),
      | other => panic!("no actor performs `{other}`"),
    };
    let (queues, answers) = {
      let scene = self.scene();
      (scene.queues.load(Ordering::SeqCst), scene.answers.load(Ordering::SeqCst))
    };
    let seen = self.seen();
    match key {
      | Key::First => seen.first = pool,
      | Key::Second => seen.second = pool,
    }
    (seen.queues, seen.answers) = (queues, answers);
    Ok(())
  }

  fn observation(&self) -> Pools {
    self.seen.clone().expect("a walk starts with `init`")
  }

  fn house(&mut self) -> &mut House {
    &mut self.scene().house
  }

  fn name_of(&self, _actor: &ActorRef) -> Option<String> {
    None
  }
}

const SPEC: &str = "../kernel/specs/interface/balancing_pool_mailbox_contract.qnt";
const WALKS: Walks = Walks { spec: "balancing_pool_mailbox_contract", init: "init", step: "step", count: 60, steps: 8 };

fn replay(walks: Walks, mode: ReplayMode) -> Outcome {
  let log = SharedLog::default();
  let driver = Replay::new(TwoPools::default(), &log);
  let config = Config {
    test_name: format!("{} by {}", walks.spec, walks.step),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some(walks.spec.into()),
      init: Some(walks.init.into()),
      step: Some(walks.step.into()),
      max_samples: Some(walks.count),
      max_steps: Some(walks.steps),
      seed: "0x2403".into(),
    },
  };
  let replayed = if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  };
  Outcome::new(walks, replayed, &log)
}

fn assert_matches_the_model(mode: ReplayMode) {
  replay(WALKS, mode).assert_agreement(&["init", "boot", "create", "ask", "grow", "rest"]);
}

fn assert_differs_from_each_broken_pool(mode: ReplayMode) {
  assert_each_is_caught(
    WALKS,
    &[
      Broken {
        init: "init",
        step: "mutantStepMailboxIsIgnored",
        count: 60,
        caught: &[("mutantMailboxIsIgnored", &["queues"])],
      },
      Broken {
        init: "init",
        step: "mutantStepQueuePerRoutee",
        count: 200,
        caught: &[("mutantQueuePerRoutee", &["queues"])],
      },
      Broken {
        init: "init",
        step: "mutantStepWildcardNamesTheMailbox",
        count: 60,
        caught: &[("mutantWildcardNamesTheMailbox", &["queues"])],
      },
      Broken {
        init: "init",
        step: "mutantStepSingleConsumerIsShared",
        count: 60,
        caught: &[("mutantSingleConsumerIsShared", &["pool"])],
      },
      Broken {
        init: "init",
        step: "mutantStepUnknownCountsAsNone",
        count: 60,
        caught: &[("mutantUnknownCountsAsNone", &["pool"])],
      },
      Broken {
        init: "init",
        step: "mutantStepWrongTypeCountsAsNone",
        count: 60,
        caught: &[("mutantWrongTypeCountsAsNone", &["pool"])],
      },
      Broken {
        init: "init",
        step: "mutantStepQuotedPathIsAbsent",
        count: 200,
        caught: &[("mutantQuotedPathIsAbsent", &["queues"])],
      },
      Broken {
        init: "init",
        step: "mutantStepQuotedDotSeparates",
        count: 60,
        caught: &[("mutantQuotedDotSeparates", &["queues"])],
      },
      Broken {
        init: "init",
        step: "mutantStepDottedNameFindsItsSection",
        count: 60,
        caught: &[("mutantDottedNameFindsItsSection", &["queues"])],
      },
    ],
    |walks| replay(walks, mode),
  );
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn the_routees_share_the_mailbox_that_the_deployment_names() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn a_pool_differs_from_each_broken_one() {
  assert_differs_from_each_broken_pool(mode_of_the_run());
}

#[test]
fn the_routees_share_the_mailbox_that_the_deployment_names_in_the_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn a_pool_differs_from_each_broken_one_in_the_cached_walks() {
  assert_differs_from_each_broken_pool(ReplayMode::Cache);
}
