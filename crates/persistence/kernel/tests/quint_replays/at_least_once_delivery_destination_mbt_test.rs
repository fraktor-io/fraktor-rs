// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `at_least_once_delivery_destination_contract.qnt` on a persistent actor and its three
//! destinations, in a system that moves only when a step says so.

use std::{
  collections::BTreeSet,
  future::{ready, Ready},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_selection::ActorSelection,
    actor_system::ActorSystem,
    dead_letter::{AllDeadLetters, SuppressedDeadLetter},
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    receive_timeout::{ReceiveTimeout, ReceiveTimeoutSetting},
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::message_queue::MessageQueueFactory,
  event::EventClass,
  message::Message,
  sync::Arc as KernelArc,
};
use fraktor_persistence_kernel::{
  classic::{
    AtLeastOnceDeliveryConfig, CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext,
    RecoveryEvent,
  },
  delivery::DeliveryError,
  extension::{PersistenceSetup, PluginSettings},
  journal::{AsyncWriteJournal, JournalSettings},
};
use fraktor_persistence_port::journal::{
  JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  holding_mailbox::HoldingMailbox,
  manual_system::{HandClock, ManualBoundary},
  mbt_support_test::{pick, run_cached_mbt, run_mbt, Walks},
};

const SPEC: &str = "specs/interface/at_least_once_delivery_destination_contract.qnt";
const JOURNAL: &str = "journal-of-one-actor";
const MAILBOX: &str = "holding-mailbox";
const REDELIVER_INTERVAL: Duration = Duration::from_millis(100);
const TICK: Duration = Duration::from_millis(50);
/// Ends between the second and the third tick.
const RECEIVE_TIMEOUT: Duration = Duration::from_millis(125);

/// A variant without a value, as a trace writes it.
#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct Tag {
  tag: String,
}

impl Tag {
  fn new(tag: &str) -> Self {
    Self { tag: tag.to_owned() }
  }
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct Arrival {
  id: u64,
  by: Tag,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  phase: Tag,
  last_id: u64,
  unconfirmed: BTreeSet<u64>,
  arrived: BTreeSet<Arrival>,
  answer: Tag,
  timeouts: u64,
  lost: u64,
  suppressed: u64,
}

impl Observed {
  fn new() -> Self {
    Self {
      phase: Tag::new("NotStarted"),
      last_id: 0,
      unconfirmed: BTreeSet::new(),
      arrived: BTreeSet::new(),
      answer: Tag::new("Accepted"),
      timeouts: 0,
      lost: 0,
      suppressed: 0,
    }
  }
}

type Observation = Arc<Mutex<Observed>>;

/// Keeps the events of the one actor.
#[derive(Clone, Default)]
struct OneActorJournal(Arc<Mutex<Vec<JournalRecord>>>);

impl JournalPort for OneActorJournal {
  type WriteFuture<'a> = Ready<WriteResult>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    self.0.lock().expect("journal").extend(batches.iter().flat_map(|batch| batch.records().iter().cloned()));
    ready(Ok(batches.iter().map(|_| Ok(())).collect()))
  }

  fn replay_messages<'a>(
    &'a self,
    _: &'a str,
    from: u64,
    to: u64,
    _: u64,
    mut callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let records = self.0.lock().expect("journal").clone();
    ready(records.into_iter().filter(|record| (from..=to).contains(&record.sequence_nr)).try_for_each(&mut callback))
  }

  fn read_highest_sequence_nr(&self, _: &str, _: u64) -> Self::HighestSeqNrFuture<'_> {
    ready(Ok(self.0.lock().expect("journal").last().map_or(0, |record| record.sequence_nr)))
  }

  fn delete_messages_to(&self, _: &str, _: u64) -> Self::DeleteFuture<'_> {
    ready(Ok(()))
  }
}

/// The delivery with this id.
struct Delivered(u64);

/// Notes the deliveries that reach it.
struct Destination {
  by: &'static str,
  observed: Observation,
}

impl Actor for Destination {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Delivered(id) = message.downcast_ref().expect("a delivery");
    self.observed.lock().expect("observed").arrived.insert(Arrival { id: *id, by: Tag::new(self.by) });
    Ok(())
  }
}

/// Counts the dead letters of the actor under test. A tick names the actor as its sender
/// (`AtLeastOnceDelivery.scala:253-254`).
struct DeadLetters {
  actor: ActorRef,
  observed: Observation,
}

impl Actor for DeadLetters {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let mut observed = self.observed.lock().expect("observed");
    let suppressed = message.downcast_ref::<SuppressedDeadLetter>();
    if suppressed.is_some_and(|letter| letter.sender() == &self.actor) {
      observed.suppressed += 1;
    } else {
      observed.lost += 1;
    }
    Ok(())
  }
}

/// Writes one event, which names a destination.
struct Writer;

impl PersistentActorBehavior for Writer {
  fn persistence_id(&self) -> &str {
    "at-least-once-destination"
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, event: Message) -> Result<(), ActorError> {
    ctx.persist(event, |_, _, _| Ok(()))
  }
}

enum Command {
  Deliver(String),
  Confirm(u64),
}

struct Deliverer {
  observed: Observation,
  destinations: [ActorRef; 3],
}

impl Deliverer {
  fn note(&self, given: Result<(), DeliveryError>) {
    let answer = match given {
      | Ok(()) => "Accepted",
      | Err(DeliveryError::WildcardSelection) => "WildcardRefused",
      | Err(DeliveryError::MaxUnconfirmedExceeded { .. }) => "LimitReached",
      | Err(other) => panic!("another refusal: {other}"),
    };
    self.observed.lock().expect("observed").answer = Tag::new(answer);
  }

  /// The selection of a destination, or `None` for the path of the first one.
  fn selection(&self, by: &str, ctx: &ActorContext<'_>) -> Option<ActorSelection> {
    let [_, from_the_root, from_the_actor] = &self.destinations;
    match by {
      | "Path" => None,
      | "Selection" => Some(ctx.actor_selection(&from_the_root.path())),
      | "RelativeSelection" => {
        Some(ActorSelection::from_path(ctx.self_ref(), &format!("../{}", from_the_actor.path().name())))
      },
      | "Wildcard" => Some(ActorSelection::from_path(ctx.self_ref(), "../*")),
      | other => panic!("unknown destination {other}"),
    }
  }

  fn see(&self, last_id: u64, unconfirmed: impl Iterator<Item = u64>) {
    let mut observed = self.observed.lock().expect("observed");
    observed.last_id = last_id;
    observed.unconfirmed = unconfirmed.collect();
  }
}

impl PersistentActorBehavior for Deliverer {
  fn persistence_id(&self) -> &str {
    "at-least-once-destination"
  }

  fn at_least_once_delivery_config(&self, defaults: AtLeastOnceDeliveryConfig) -> Option<AtLeastOnceDeliveryConfig> {
    Some(defaults)
  }

  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    ctx.set_receive_timeout(ReceiveTimeoutSetting::Finite(RECEIVE_TIMEOUT));
    Ok(())
  }

  fn receive_recover(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    match event {
      | RecoveryEvent::Event(repr) => {
        let by: &String = repr.payload.downcast_ref().expect("the name of a destination");
        let build = |id| Message::new(Delivered(id));
        let given = match self.selection(by, ctx.actor_context()) {
          | None => ctx.deliver(self.destinations[0].path(), build),
          | Some(selection) => ctx.deliver_to_selection(&selection, build),
        };
        self.note(given);
      },
      | RecoveryEvent::RecoveryCompleted => self.observed.lock().expect("observed").phase = Tag::new("Running"),
      | RecoveryEvent::SnapshotOffer(_) => panic!("there is no snapshot"),
    }
    let snapshot = ctx.get_delivery_snapshot().expect("delivery is on");
    self.see(snapshot.current_delivery_id, snapshot.unconfirmed_deliveries.iter().map(|d| d.delivery_id));
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if message.is::<ReceiveTimeout>() {
      self.observed.lock().expect("observed").timeouts += 1;
      return Ok(());
    }
    match message.downcast_ref::<Command>().expect("a command") {
      | Command::Deliver(by) => {
        let build = |id| Message::new(Delivered(id));
        let given = match self.selection(by, ctx.actor_context()) {
          | None => ctx.deliver(self.destinations[0].path(), build),
          | Some(selection) => ctx.deliver_to_selection(&selection, build),
        };
        self.note(given);
      },
      | Command::Confirm(id) => assert!(ctx.confirm_delivery(*id), "the delivery waits for its confirmation"),
    }
    let snapshot = ctx.get_delivery_snapshot().expect("delivery is on");
    self.see(snapshot.current_delivery_id, snapshot.unconfirmed_deliveries.iter().map(|d| d.delivery_id));
    Ok(())
  }

  fn post_stop(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.observed.lock().expect("observed").phase = Tag::new("Stopped");
    Ok(())
  }
}

struct World {
  system: ActorSystem,
  clock: HandClock,
  mailbox: Arc<HoldingMailbox>,
  observed: Observation,
  actor: Option<ActorRef>,
}

impl World {
  fn new() -> Self {
    let journal = OneActorJournal::default();
    let persistence = PersistenceSetup::new()
      .with_plugin(
        JOURNAL,
        PluginSettings::new(move |_, _| {
          let journal = journal.clone();
          Ok(AsyncWriteJournal::props(move || journal.clone()))
        })
        .with_journal(JournalSettings::new()),
      )
      .with_default_journal(JOURNAL)
      .with_at_least_once_delivery(AtLeastOnceDeliveryConfig {
        redeliver_interval: REDELIVER_INTERVAL,
        redelivery_burst_limit: 10,
        warn_after_number_of_unconfirmed_attempts: 1_000,
        max_unconfirmed_messages: 2,
      });
    let clock = HandClock::default();
    let mailbox = Arc::new(HoldingMailbox::default());
    let factory: Arc<dyn MessageQueueFactory> = mailbox.clone();
    let mut dispatch = DispatchSettings::new();
    dispatch.set_mailbox_kind(MAILBOX, MailboxKind::Custom(factory, MailboxSemantics::Unbounded));
    let setup = ActorSystemSetup::empty()
      .with_setup(persistence)
      .with_setup(ClockSetup::new(KernelArc::new(clock.clone())))
      .with_setup(dispatch);
    let system = ActorSystem::with_setup("DeliveryDestination", Arc::new(ManualBoundary::new()), setup);
    Self { system, clock, mailbox, observed: Arc::new(Mutex::new(Observed::new())), actor: None }
  }

  fn tell(&mut self, command: Command) {
    let actor = self.actor.as_ref().expect("the actor has started");
    actor.tell(command, actor.no_sender());
    self.system.run_until_idle();
  }

  /// Recovers the actor from a journal whose one event names `by`.
  fn recover(&mut self, by: Tag) {
    let writer = self.system.actor_of(EventsourcedActor::props(|| Writer));
    writer.tell(by.tag, writer.no_sender());
    self.system.run_until_idle();
    self.system.stop(&writer);
    self.system.run_until_idle();

    let destinations = ["Path", "Selection", "RelativeSelection"].map(|by| {
      let observed = Arc::clone(&self.observed);
      self.system.actor_of(Props::new(move || Destination { by, observed: Arc::clone(&observed) }))
    });
    let observed = Arc::clone(&self.observed);
    let props = EventsourcedActor::props(move || Deliverer {
      observed: Arc::clone(&observed),
      destinations: destinations.clone(),
    });
    let actor = self.system.actor_of(props.with_mailbox(MAILBOX));
    self.actor = Some(actor.clone());
    let observed = Arc::clone(&self.observed);
    let listener =
      self.system.actor_of(Props::new(move || DeadLetters { actor: actor.clone(), observed: Arc::clone(&observed) }));
    assert!(self.system.event_stream().subscribe(Some(listener), EventClass::of::<AllDeadLetters>()));
    self.system.run_until_idle();
  }

  fn pass(&mut self) {
    self.clock.pass(TICK);
    self.system.run_until_idle();
  }

  /// Lets a tick arrive in the mailbox of an actor that is about to stop.
  fn stop_before_the_tick(&mut self) {
    self.mailbox.queue().hold();
    self.pass();
    let ticks = self.mailbox.queue().stop_holding();
    let expected = usize::from(!self.observed.lock().expect("observed").unconfirmed.is_empty());
    assert_eq!(ticks, expected, "a tick comes while a delivery waits for its confirmation");
    assert_eq!(self.mailbox.queue().release(), ticks);
    let actor = self.actor.as_ref().expect("the actor has started");
    self.system.stop(actor);
    self.system.run_until_idle();
  }
}

struct DestinationDriver(World);

impl DestinationDriver {
  fn new() -> Self {
    Self(World::new())
  }
}

impl ReplayDriver for DestinationDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "observed"], nondet: &[] }
  }

  /// A broken version makes the step of the sound one.
  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let world = &mut self.0;
    match step.action_taken() {
      | "init" => *world = World::new(),
      | "recover" => world.recover(pick(step, "by")),
      | "deliver" => world.tell(Command::Deliver(pick::<Tag>(step, "by").tag)),
      | "confirm" => world.tell(Command::Confirm(pick(step, "id"))),
      | "pass" | "mutantTickKeepsTheActorAwake" => world.pass(),
      | "stopBeforeTheTick" | "mutantTickIsADeadLetter" => world.stop_before_the_tick(),
      | "rest" => world.pass(),
      | "mutantRefusalTakesAnId" | "mutantLimitHidesTheWildcard" => world.tell(Command::Deliver("Wildcard".to_owned())),
      | "mutantRecoverySkipsTheDelivery" => world.recover(Tag::new("Selection")),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.observed.lock().expect("observed").clone())
  }
}

impl Driver for DestinationDriver {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<DestinationDriver> for Observed {
  fn from_driver(driver: &DestinationDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

/// Replays walks through a step relation of the contract, from Quint or from the cache.
fn follow(mode: ReplayMode, step: &str) -> Result<usize, String> {
  let driver = DestinationDriver::new();
  match mode {
    | ReplayMode::Cache => run_cached_mbt(SPEC, step, driver),
    | ReplayMode::Live => run_mbt(SPEC, &Walks { edits: &[], step, count: 40, steps: 12 }, driver),
  }
}

fn assert_deliveries_like_the_contract(mode: ReplayMode) {
  let states = follow(mode, "step").unwrap_or_else(|difference| panic!("{difference}"));
  assert!(states > 500, "replayed only {states} states");
}

/// Each broken version shows in the step that is broken.
fn assert_finds_each_broken_contract(mode: ReplayMode) {
  let versions = [
    ("mutantRefusalTakesAnId", "lastId: expected "),
    ("mutantLimitHidesTheWildcard", r#"answer: expected {"tag":"LimitReached"}, got {"tag":"WildcardRefused"}"#),
    ("mutantTickKeepsTheActorAwake", "timeouts: expected "),
    ("mutantTickIsADeadLetter", "lost: expected 1, got 0"),
    ("mutantRecoverySkipsTheDelivery", "arrived: expected [], got "),
  ];
  for (broken, field) in versions {
    let difference = follow(mode, &format!("{broken}Step")).expect_err(broken);
    assert!(difference.contains(&format!(" {broken}.{field}")), "{broken} elsewhere: {difference}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn at_least_once_deliveries_reach_the_destinations_of_the_contract() {
  assert_deliveries_like_the_contract(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn at_least_once_deliveries_leave_each_broken_contract_where_it_differs() {
  assert_finds_each_broken_contract(mode_of_the_run());
}

#[test]
fn at_least_once_deliveries_follow_the_cached_walks() {
  assert_deliveries_like_the_contract(ReplayMode::Cache);
}

#[test]
fn at_least_once_deliveries_leave_each_cached_broken_contract() {
  assert_finds_each_broken_contract(ReplayMode::Cache);
}
