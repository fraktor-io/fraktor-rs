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

//! Replays `persistence_classic_eventsourced_contract.qnt` against a real
//! [`EventsourcedActor`] hosted in an [`ActorSystem`] wired to `/system/recoveryPermitter`
//! and [`AsyncWriteJournal`] (#2798).
//!
//! The journal port keeps each write open until the driver answers it, so commands reach the actor
//! while its events are pending, as `SteppingInmemJournal` allows in Pekko's `PersistentActorSpec`. It also
//! lets the driver lead the recovery of a new incarnation event by event (#3695).

use std::{
  collections::{BTreeMap, BTreeSet, VecDeque},
  future::{ready, Future, Ready},
  panic::panic_any,
  pin::Pin,
  sync::{
    atomic::{AtomicU32, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dispatch_settings::{CapacityLimit, DispatchSettings, MailboxDefinition},
    error::IllegalStateError,
    setup::{ActorSystemSetup, ClockSetup},
    supervision::{ActorError, Directive, FailureCause, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  drop_one_by_one::DropOneByOne,
  executor::ShardBoundary,
  message::Message,
  sync::Arc as KernelArc,
};
use fraktor_actor_port::{supervision::FailureCatcher, Clock};
use fraktor_persistence_kernel::{
  classic::{
    AtLeastOnceDeliveryConfig, CommandContext, EventsourcedActor, EventsourcedError, InternalStashOverflowStrategy,
    PersistentActorBehavior, RecoveryContext, RecoveryEvent,
  },
  delivery::{DeliverySnapshot, UnconfirmedDelivery},
  extension::{PersistenceSetup, PluginSettings},
  journal::{
    protocol::{DeleteMessagesFailure, DeleteMessagesSuccess},
    AsyncWriteJournal, JournalSettings, ReplayFilterSettings,
  },
  replay::ReplayFilterMode,
};
use fraktor_persistence_port::journal::{
  JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  led_replay::{LedReplay, ReplayLead},
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
};

const SPEC: &str = "specs/interface/persistence_classic_eventsourced_contract.qnt";
const JOURNAL: &str = "gated-journal";
const CAP: usize = 3;
const AFTER_DEFER: i64 = 100;
const NESTED: i64 = 200;
const DELETE_ALL: i64 = 999;
const RESTORED: u64 = 50;
/// More than one run of the model needs.
const MAX_RESTARTS: u32 = 10;
/// Shorter than every timeout of the journal, so that ticks do not fail an open write.
const REDELIVER_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Obs {
  log: Vec<i64>,
  rejected: Vec<i64>,
  overflowed: i64,
  restarts: i64,
  deleted: Vec<i64>,
  refused: Vec<i64>,
  unconfirmed: Vec<i64>,
  delivered: Vec<i64>,
}

/// Moves only when the driver ticks.
#[derive(Clone, Default)]
struct HandClock(Arc<AtomicU32>);

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    REDELIVER_INTERVAL * self.0.load(Ordering::SeqCst)
  }
}

struct ManualBoundary(ChannelBoundary);

impl ShardBoundary for ManualBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.0.failure_catcher()
  }

  fn close(&self) {
    self.0.close();
  }
}

/// The answer to one write, and the waker of the journal actor that waits for it.
#[derive(Default)]
struct Answer {
  result: Option<WriteResult>,
  waker: Option<Waker>,
}

struct GatedWrite(Arc<Mutex<Answer>>);

impl Future for GatedWrite {
  type Output = WriteResult;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<WriteResult> {
    let mut answer = self.0.lock().expect("answer");
    if let Some(result) = answer.result.take() {
      return Poll::Ready(result);
    }
    answer.waker = Some(context.waker().clone());
    Poll::Pending
  }
}

/// A write the journal has not answered: its size in batches, and where to answer it.
type OpenWrite = (usize, Arc<Mutex<Answer>>);

#[derive(Clone, Default)]
struct GatedJournal {
  records: Arc<Mutex<BTreeMap<String, Vec<JournalRecord>>>>,
  open: Arc<Mutex<VecDeque<OpenWrite>>>,
  next_lead: Arc<Mutex<Option<ReplayLead>>>,
}

impl GatedJournal {
  /// Returns what leads the next replay. The ones after it are free again.
  fn lead_next_replay(&self) -> ReplayLead {
    let lead = ReplayLead::default();
    *self.next_lead.lock().expect("lead") = Some(lead.clone());
    lead
  }

  fn answer(&self, accept: bool) {
    let (batches, answer) = self.open.lock().expect("open writes").pop_front().expect("an open write");
    let result = || if accept { Ok(()) } else { Err(JournalError::Rejected("refused".into())) };
    let waker = {
      let mut answer = answer.lock().expect("answer");
      answer.result = Some(Ok((0..batches).map(|_| result()).collect()));
      answer.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

impl JournalPort for GatedJournal {
  type WriteFuture<'a> = GatedWrite;
  type ReplayFuture<'a> = LedReplay;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let answer = Arc::new(Mutex::new(Answer::default()));
    self.open.lock().expect("open writes").push_back((batches.len(), Arc::clone(&answer)));
    let mut store = self.records.lock().expect("journal");
    for batch in batches {
      store.entry(batch.persistence_id().to_owned()).or_default().extend(batch.records().iter().cloned());
    }
    GatedWrite(answer)
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let store = self.records.lock().expect("journal");
    let rows = store.get(persistence_id).into_iter().flatten();
    let wanted = rows.filter(|row| (from_sequence_nr..=to_sequence_nr).contains(&row.sequence_nr) && !row.deleted);
    let records = wanted.take(usize::try_from(max).unwrap_or(usize::MAX)).cloned().collect();
    LedReplay::new(records, callback, self.next_lead.lock().expect("lead").take())
  }

  fn read_highest_sequence_nr(&self, persistence_id: &str, from_sequence_nr: u64) -> Self::HighestSeqNrFuture<'_> {
    let store = self.records.lock().expect("journal");
    let highest = store
      .get(persistence_id)
      .and_then(|rows| rows.iter().map(|r| r.sequence_nr).max())
      .unwrap_or(0)
      .max(from_sequence_nr);
    ready(Ok(highest))
  }

  fn delete_messages_to(&self, persistence_id: &str, to_sequence_nr: u64) -> Self::DeleteFuture<'_> {
    let mut store = self.records.lock().expect("journal");
    if let Some(rows) = store.get_mut(persistence_id) {
      for row in rows.iter_mut() {
        if row.sequence_nr <= to_sequence_nr {
          row.deleted = true;
        }
      }
    }
    ready(Ok(()))
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum CommandKind {
  Persist,
  PersistAll,
  PersistAllEmpty,
  PersistAllAsync,
  PersistAllAsyncEmpty,
  PersistAllNested,
  PersistAsync,
  Defer,
  DeferAsync,
  Stash,
  UnstashAll,
  PersistFail,
  PersistStash,
  AsyncPersist,
  AsyncPanic,
  DeferPanic,
  DeleteLast,
  DeleteBeyond,
  DeleteAll,
  Deliver,
  Confirm,
  Restore,
}

struct NonCloneCounter(i64);

impl NonCloneCounter {
  fn next(&mut self) -> i64 {
    self.0 += 1;
    self.0
  }
}

#[derive(Clone)]
struct TestCommand {
  id: i64,
  kind: CommandKind,
}

struct Overflowed;

/// The sender of every command: it counts the replies of the overflow strategy.
struct Sender(Arc<Mutex<Obs>>);

impl Actor for Sender {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Overflowed>() {
      self.0.lock().expect("obs").overflowed += 1;
    }
    Ok(())
  }
}

/// The destination of the at-least-once deliveries, whose message is the delivery id.
struct Destination(Arc<Mutex<Obs>>);

impl Actor for Destination {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.lock().expect("obs").delivered.push(delivery_id(*message.downcast_ref::<u64>().expect("delivery id")));
    Ok(())
  }
}

fn delivery_id(id: u64) -> i64 {
  i64::try_from(id).expect("a small delivery id")
}

/// The model's number for a deletion up to `to`.
fn deletion(to: u64) -> i64 {
  if to == u64::MAX {
    DELETE_ALL
  } else {
    i64::try_from(to).expect("a small sequence number")
  }
}

/// The number up to which `kind` deletes when the last one is `last`.
fn bound(kind: CommandKind, last: u64) -> u64 {
  match kind {
    | CommandKind::DeleteAll => u64::MAX,
    | CommandKind::DeleteBeyond => last + 1,
    | _ => last,
  }
}

type Outcome = Result<(), ActorError>;

/// The payload with which a handler panics.
struct HandlerPanic;

/// The parent of the persistent actor. It resumes after a [`HandlerPanic`] and restarts after an error.
struct Supervisor {
  props: Props,
  child: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for Supervisor {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Outcome {
    *self.child.lock().expect("child") = Some(ctx.actor_of(self.props.clone(), "persistent").expect("child"));
    Ok(())
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Outcome {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(MAX_RESTARTS).with_decider(|_: &ActorRef, cause: &FailureCause| {
      if cause.is::<HandlerPanic>() {
        Directive::Resume
      } else {
        Directive::Restart
      }
    })
  }
}

struct ContractBehavior {
  obs: Arc<Mutex<Obs>>,
  released: Arc<Mutex<BTreeSet<i64>>>,
  /// The deletion that the next recovery event asks for.
  request: Arc<Mutex<Option<CommandKind>>>,
  overflowed: Message,
  destination: ActorPath,
}

impl ContractBehavior {
  fn batch(ctx: &mut CommandContext<'_, '_, Self>, id: i64, kind: CommandKind) -> Outcome {
    let size = if matches!(kind, CommandKind::PersistAllEmpty | CommandKind::PersistAllAsyncEmpty) { 0 } else { 3 };
    // Use the journal's built-in integer serializer for the command id and event position.
    let events = (1_i64..=size).map(|index| Message::new(id * 10 + index)).collect();
    let mut counter = NonCloneCounter(0);
    let handler = move |this: &mut Self, ctx: &mut CommandContext<'_, '_, Self>, event: Message| {
      let position = *event.downcast_ref::<i64>().expect("batch event");
      this.log(position * 10 + counter.next());
      if matches!(kind, CommandKind::PersistAllNested) && position % 10 == 1 {
        ctx.persist(Message::new(NESTED + position / 10), Self::log_event)?;
      }
      Ok(())
    };
    if matches!(kind, CommandKind::PersistAllAsync | CommandKind::PersistAllAsyncEmpty) {
      ctx.persist_all_async(events, handler)
    } else {
      ctx.persist_all(events, handler)
    }
  }

  fn log(&self, value: i64) {
    self.obs.lock().expect("obs").log.push(value);
  }

  fn observe_deliveries(&self, ctx: &CommandContext<'_, '_, Self>) {
    let snapshot = ctx.get_delivery_snapshot().expect("at-least-once delivery is on");
    let ids: Vec<_> =
      snapshot.unconfirmed_deliveries.iter().map(|delivery| delivery_id(delivery.delivery_id)).collect();
    assert_eq!(ctx.number_of_unconfirmed(), ids.len() as u64);
    self.obs.lock().expect("obs").unconfirmed = ids;
  }

  #[expect(clippy::unnecessary_wraps, reason = "persist and defer take a handler that returns a Result")]
  fn log_event(&mut self, _: &mut CommandContext<'_, '_, Self>, event: Message) -> Outcome {
    self.log(*event.downcast_ref::<i64>().expect("event"));
    Ok(())
  }

  fn fail(&mut self, ctx: &mut CommandContext<'_, '_, Self>, event: Message) -> Outcome {
    self.log_event(ctx, event)?;
    Err(IllegalStateError::new("boom".into()).into())
  }

  fn panic_in_handler(&mut self, ctx: &mut CommandContext<'_, '_, Self>, event: Message) -> Outcome {
    self.log_event(ctx, event)?;
    panic_any(HandlerPanic)
  }

  #[expect(clippy::unnecessary_wraps, reason = "persist and defer take a handler that returns a Result")]
  fn stash_in_handler(&mut self, ctx: &mut CommandContext<'_, '_, Self>, event: Message) -> Outcome {
    let id = *event.downcast_ref::<i64>().expect("event");
    let refused =
      ctx.stash().is_err_and(|error| error.downcast_ref() == Some(&EventsourcedError::StashInPersistCallback));
    self.log(if refused { -id } else { id });
    Ok(())
  }

  fn persist_in_handler(&mut self, ctx: &mut CommandContext<'_, '_, Self>, event: Message) -> Outcome {
    let id = *event.downcast_ref::<i64>().expect("event");
    self.log(id);
    ctx.persist(Message::new(NESTED + id), Self::log_event)
  }
}

impl PersistentActorBehavior for ContractBehavior {
  fn persistence_id(&self) -> &str {
    "classic-contract"
  }

  fn internal_stash_overflow_strategy(&self) -> Option<InternalStashOverflowStrategy> {
    Some(InternalStashOverflowStrategy::ReplyTo(self.overflowed.clone()))
  }

  fn at_least_once_delivery_config(&self, defaults: AtLeastOnceDeliveryConfig) -> Option<AtLeastOnceDeliveryConfig> {
    Some(AtLeastOnceDeliveryConfig {
      redeliver_interval: REDELIVER_INTERVAL,
      warn_after_number_of_unconfirmed_attempts: 100,
      ..defaults
    })
  }

  fn receive_recover(&mut self, ctx: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Outcome {
    if let Some(kind) = self.request.lock().expect("request").take() {
      assert_eq!(ctx.recovery_running(), matches!(event, RecoveryEvent::Event(_)));
      ctx.delete_messages(bound(kind, ctx.last_sequence_nr()));
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Outcome {
    if let Some(done) = message.downcast_ref::<DeleteMessagesSuccess>() {
      self.obs.lock().expect("obs").deleted.push(deletion(done.to_sequence_nr));
      return Ok(());
    }
    if let Some(failed) = message.downcast_ref::<DeleteMessagesFailure>() {
      self.obs.lock().expect("obs").refused.push(deletion(failed.to_sequence_nr));
      return Ok(());
    }
    let Some(TestCommand { id, kind }) = message.downcast_ref::<TestCommand>().cloned() else {
      return Ok(());
    };
    let event = Message::new(id);
    match kind {
      | CommandKind::PersistAll
      | CommandKind::PersistAllAsync
      | CommandKind::PersistAllNested
      | CommandKind::PersistAllEmpty
      | CommandKind::PersistAllAsyncEmpty => Self::batch(ctx, id, kind),
      | CommandKind::Persist => ctx.persist(event, Self::log_event),
      | CommandKind::PersistFail => ctx.persist(event, Self::fail),
      | CommandKind::PersistStash => ctx.persist(event, Self::stash_in_handler),
      | CommandKind::PersistAsync => ctx.persist_async(event, Self::log_event),
      | CommandKind::AsyncPersist => ctx.persist_async(event, Self::persist_in_handler),
      | CommandKind::AsyncPanic => ctx.persist_async(event, Self::panic_in_handler),
      | CommandKind::DeferPanic => {
        ctx.defer(self, event, Self::panic_in_handler)?;
        self.log(AFTER_DEFER + id);
        Ok(())
      },
      | CommandKind::Defer => {
        ctx.defer(self, event, Self::log_event)?;
        self.log(AFTER_DEFER + id);
        Ok(())
      },
      | CommandKind::DeferAsync => {
        ctx.defer_async(self, event, Self::log_event)?;
        self.log(AFTER_DEFER + id);
        Ok(())
      },
      | CommandKind::Stash => {
        if self.released.lock().expect("released").contains(&id) {
          self.log(id);
          return Ok(());
        }
        ctx.stash()?;
        self.released.lock().expect("released").insert(id);
        Ok(())
      },
      | CommandKind::UnstashAll => {
        self.log(id);
        ctx.unstash_all();
        Ok(())
      },
      | CommandKind::DeleteLast | CommandKind::DeleteBeyond | CommandKind::DeleteAll => {
        ctx.delete_messages(bound(kind, ctx.last_sequence_nr()));
        Ok(())
      },
      | CommandKind::Deliver => {
        ctx.deliver(self.destination.clone(), Message::new)?;
        self.observe_deliveries(ctx);
        Ok(())
      },
      | CommandKind::Confirm => {
        let snapshot = ctx.get_delivery_snapshot().expect("at-least-once delivery is on");
        if let Some(oldest) = snapshot.unconfirmed_deliveries.first() {
          assert!(ctx.confirm_delivery(oldest.delivery_id), "the first confirmation");
          assert!(!ctx.confirm_delivery(oldest.delivery_id), "a repeated confirmation");
        }
        self.observe_deliveries(ctx);
        Ok(())
      },
      | CommandKind::Restore => {
        ctx.set_delivery_snapshot(DeliverySnapshot {
          current_delivery_id: RESTORED,
          unconfirmed_deliveries: DropOneByOne(vec![UnconfirmedDelivery {
            delivery_id: RESTORED,
            destination: self.destination.clone(),
            message: Message::new(RESTORED),
          }]),
        });
        self.observe_deliveries(ctx);
        Ok(())
      },
    }
  }

  fn on_persist_rejected(&mut self, _: &mut CommandContext<'_, '_, Self>, _: &ActorError, event: &Message, _: u64) {
    self.obs.lock().expect("obs").rejected.push(*event.downcast_ref::<i64>().expect("event"));
  }

  fn post_restart(&mut self, ctx: &mut ActorContext<'_>, _: &FailureCause) -> Outcome {
    let mut obs = self.obs.lock().expect("obs");
    obs.restarts += 1;
    obs.unconfirmed.clear();
    drop(obs);
    self.pre_start(ctx)
  }
}

/// Starts a persistent actor under a supervisor of its own, and returns both.
fn start(system: &mut ActorSystem, props: &Props) -> (ActorRef, ActorRef) {
  let child = Arc::new(Mutex::new(None));
  let (props, started) = (props.clone(), Arc::clone(&child));
  let supervisor =
    system.actor_of(Props::new(move || Supervisor { props: props.clone(), child: Arc::clone(&started) }));
  system.run_until_idle();
  let actor = child.lock().expect("child").clone().expect("a started persistent actor");
  (supervisor, actor)
}

struct ContractWorld {
  system: ActorSystem,
  props: Props,
  supervisor: ActorRef,
  actor: ActorRef,
  sender: ActorRef,
  journal: GatedJournal,
  lead: ReplayLead,
  request: Arc<Mutex<Option<CommandKind>>>,
  clock: HandClock,
  obs: Arc<Mutex<Obs>>,
}

impl ContractWorld {
  fn new() -> Self {
    let journal = GatedJournal::default();
    let port = journal.clone();
    let persistence = PersistenceSetup::new()
      .with_plugin(
        JOURNAL,
        PluginSettings::new(move |_, _| {
          let port = port.clone();
          Ok(AsyncWriteJournal::props(move || port.clone()))
        })
        // The filter keeps the events until the replay ends (`ReplayFilter.scala:84-88,167-172`).
        .with_journal(
          JournalSettings::new().with_replay_filter(ReplayFilterSettings::new().with_mode(ReplayFilterMode::Off)),
        ),
      )
      .with_default_journal(JOURNAL);
    let clock = HandClock::default();
    let mut mailboxes = DispatchSettings::new();
    mailboxes.define_mailbox(
      "pekko.actor.default-mailbox",
      MailboxDefinition::new(None, Some(CapacityLimit::from_count(CAP))),
    );
    let setup = ActorSystemSetup::empty()
      .with_setup(persistence)
      .with_setup(mailboxes)
      .with_setup(ClockSetup::new(KernelArc::new(clock.clone())));
    let boundary = Arc::new(ManualBoundary(ChannelBoundary::new()));
    let mut system = ActorSystem::with_setup("ClassicContract", boundary, setup);
    let obs = Arc::new(Mutex::new(Obs::default()));
    let replies = Arc::clone(&obs);
    let sender = system.actor_of(Props::new(move || Sender(Arc::clone(&replies))));
    let deliveries = Arc::clone(&obs);
    let destination = system.actor_of(Props::new(move || Destination(Arc::clone(&deliveries)))).path();
    let seen = Arc::clone(&obs);
    let released = Arc::new(Mutex::new(BTreeSet::new()));
    let request = Arc::new(Mutex::new(None));
    let asked = Arc::clone(&request);
    let props = EventsourcedActor::props(move || ContractBehavior {
      obs: Arc::clone(&seen),
      released: Arc::clone(&released),
      request: Arc::clone(&asked),
      overflowed: Message::new(Overflowed),
      destination: destination.clone(),
    });
    let (supervisor, actor) = start(&mut system, &props);
    Self { system, props, supervisor, actor, sender, journal, lead: ReplayLead::default(), request, clock, obs }
  }

  /// Starts a new incarnation, which waits for the first event of its replay.
  fn recover(&mut self) {
    self.system.stop(&self.supervisor);
    self.system.run_until_idle();
    self.obs.lock().expect("obs").unconfirmed.clear();
    self.lead = self.journal.lead_next_replay();
    (self.supervisor, self.actor) = start(&mut self.system, &self.props);
  }

  /// Lets the replay go on with `step`, at which `receive_recover` asks for the deletion `kind`.
  fn lead(&mut self, kind: CommandKind, step: impl FnOnce(&ReplayLead)) {
    *self.request.lock().expect("request") = Some(kind);
    step(&self.lead);
    self.system.run_until_idle();
    assert!(self.request.lock().expect("request").is_none(), "receive_recover asks for the deletion");
  }

  fn send(&mut self, id: i64, kind: CommandKind) {
    self.actor.tell(TestCommand { id, kind }, self.sender.clone());
    self.system.run_until_idle();
  }

  // The reachability witness ends as the journal starts answering. Leave the
  // individual event callbacks pending, unlike a complete AnswerWrite turn.
  fn start_answer(&mut self, accept: bool) {
    self.journal.answer(accept);
    assert!(self.system.run_one(), "the journal starts forwarding the write responses");
  }

  fn answer_write(&mut self, accept: bool) {
    self.journal.answer(accept);
    self.system.run_until_idle();
  }

  fn tick(&mut self) {
    self.clock.0.fetch_add(1, Ordering::SeqCst);
    self.system.run_until_idle();
  }

  fn observed(&self) -> Obs {
    self.obs.lock().expect("obs").clone()
  }
}

#[derive(Default)]
struct ContractDriver {
  world: Option<ContractWorld>,
}

impl ContractDriver {
  fn world(&mut self) -> &mut ContractWorld {
    self.world.as_mut().expect("initialized")
  }
}

impl ReplayDriver for ContractDriver {
  type State = Obs;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "obs"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.world = Some(ContractWorld::new()),
      | "Send" | "Receive" => {
        self.world().send(pick(step, "id"), pick(step, "kind"));
      },
      | "StartAnswer" => self.world().start_answer(pick(step, "accept")),
      | "AnswerWrite" => self.world().answer_write(pick(step, "accept")),
      | "Tick" => self.world().tick(),
      | "Recover" => self.world().recover(),
      | "ReplayEvent" => self.world().lead(pick(step, "kind"), ReplayLead::hand_over_one),
      | "EndReplay" => self.world().lead(pick(step, "kind"), ReplayLead::end),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.world.as_ref().map_or_else(Obs::default, ContractWorld::observed))
  }
}

impl Driver for ContractDriver {
  type State = Obs;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ContractDriver> for Obs {
  fn from_driver(driver: &ContractDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

fn world_after(kinds: &[CommandKind]) -> ContractWorld {
  let mut world = ContractWorld::new();
  for (id, kind) in (1..).zip(kinds) {
    world.send(id, *kind);
  }
  world
}

#[test]
fn the_user_stash_returns_in_front_of_the_internal_stash() {
  let mut world = world_after(&[
    CommandKind::Stash,
    CommandKind::Stash,
    CommandKind::Persist,
    CommandKind::UnstashAll,
    CommandKind::Defer,
    CommandKind::PersistAsync,
  ]);
  world.answer_write(true);
  assert_eq!(world.observed().log, [3, 4, 1, 2, 5, 105]);
}

#[test]
fn the_internal_stash_keeps_the_order_of_arrival() {
  let mut world = world_after(&[CommandKind::Persist, CommandKind::Persist, CommandKind::Defer]);
  world.answer_write(true);
  assert_eq!(world.observed().log, [1]);
  world.answer_write(true);
  assert_eq!(world.observed().log, [1, 2, 3, 103]);
}

#[test]
fn a_defer_with_nothing_pending_runs_inline_and_otherwise_waits() {
  let mut world = world_after(&[
    CommandKind::Defer,
    CommandKind::PersistAsync,
    CommandKind::DeferAsync,
    CommandKind::Defer,
    CommandKind::DeferAsync,
  ]);
  assert_eq!(world.observed().log, [1, 101, 103, 104]);
  world.answer_write(true);
  assert_eq!(world.observed().log, [1, 101, 103, 104, 2, 3, 4, 5, 105]);
}

#[test]
fn a_failing_handler_restarts_and_keeps_the_order_of_arrival() {
  let mut world = world_after(&[CommandKind::Stash, CommandKind::PersistFail, CommandKind::Defer, CommandKind::Defer]);
  world.answer_write(true);
  assert_eq!(world.observed(), Obs { log: vec![2, 1, 3, 103, 4, 104], restarts: 1, ..Obs::default() });
}

#[test]
fn a_panicking_async_handler_leaves_the_next_event_to_its_own_handler() {
  let mut world = world_after(&[CommandKind::AsyncPanic, CommandKind::PersistAsync]);
  world.answer_write(true);
  world.answer_write(true);
  world.send(3, CommandKind::Defer);
  assert_eq!(world.observed(), Obs { log: vec![1, 2, 3, 103], ..Obs::default() });
}

#[test]
fn a_panicking_defer_handler_lets_the_stashed_commands_run() {
  let mut world =
    world_after(&[CommandKind::PersistAsync, CommandKind::DeferPanic, CommandKind::Defer, CommandKind::Defer]);
  world.answer_write(true);
  assert_eq!(world.observed(), Obs { log: vec![102, 1, 2, 3, 103, 4, 104], ..Obs::default() });
}

#[test]
fn a_panicking_command_lets_the_stashed_commands_run() {
  let mut world = world_after(&[CommandKind::Persist, CommandKind::DeferPanic, CommandKind::Defer, CommandKind::Defer]);
  world.answer_write(true);
  assert_eq!(world.observed(), Obs { log: vec![1, 2, 3, 103, 4, 104], ..Obs::default() });
}

#[test]
fn a_persist_handler_must_not_stash() {
  let mut world = world_after(&[CommandKind::PersistStash]);
  world.answer_write(true);
  world.send(2, CommandKind::UnstashAll);
  assert_eq!(world.observed().log, [-1, 2]);
}

#[test]
fn a_rejected_write_skips_its_handler_and_lets_the_next_command_run() {
  let mut world = world_after(&[CommandKind::Persist, CommandKind::Persist]);
  world.answer_write(false);
  world.answer_write(true);
  assert_eq!(world.observed(), Obs { log: vec![2], rejected: vec![1], ..Obs::default() });
}

#[test]
fn a_full_internal_stash_answers_with_the_overflow_reply() {
  let mut world = world_after(&[
    CommandKind::Persist,
    CommandKind::Defer,
    CommandKind::Defer,
    CommandKind::Defer,
    CommandKind::Defer,
  ]);
  assert_eq!(world.observed().overflowed, 1);
  world.answer_write(true);
  assert_eq!(world.observed().log, [1, 2, 102, 3, 103, 4, 104]);
}

/// The user stash takes its bound from the mailbox as well (`Stash.scala:150-151,181-188`). The
/// command that finds it full is lost with the incarnation, and the restart returns the others.
#[test]
fn a_full_user_stash_fails_the_command_and_restarts_the_actor() {
  let mut world = world_after(&[CommandKind::Stash; CAP]);
  assert_eq!(world.observed(), Obs::default());
  world.send(4, CommandKind::Stash);
  assert_eq!(world.observed(), Obs { log: vec![1, 2, 3], restarts: 1, ..Obs::default() });
  world.send(5, CommandKind::Defer);
  assert_eq!(world.observed().log, [1, 2, 3, 5, 105]);
}

/// `Eventsourced.scala:961-964` pops the nested persist without counting it down.
#[test]
fn a_persist_nested_in_a_persist_async_handler_keeps_the_actor_stashing() {
  let mut world = world_after(&[CommandKind::AsyncPersist]);
  world.answer_write(true);
  world.answer_write(true);
  world.send(2, CommandKind::Defer);
  world.send(3, CommandKind::Defer);
  assert_eq!(world.observed().log, [1, 201, 2, 102]);
}

/// A recovery without deliveries starts no timer, and neither does the restore
/// (`AtLeastOnceDelivery.scala:371-377,395-399`). The next deliver does, and its ticks send both.
#[test]
fn a_delivery_restored_after_an_idle_recovery_goes_out_with_the_next_timer() {
  let mut world = world_after(&[CommandKind::Restore]);
  world.tick();
  assert_eq!(world.observed().delivered, Vec::<i64>::new());
  world.send(2, CommandKind::Deliver);
  assert_eq!(world.observed().delivered, [51]);
  world.tick();
  assert_eq!(world.observed().delivered, [51, 50, 51]);
  world.tick();
  assert_eq!(world.observed().delivered, [51, 50, 51, 50, 51]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn classic_eventsourced_follows_the_model() {
  let runs = [
    ("persistAllSharedHandlerOrderAndStashingTest", 4),
    ("persistAllAsyncInterleavesAndSharesHandlerTest", 4),
    ("persistAllEmptyNoOpTest", 6),
    ("persistAllRejectedSkipsHandlerAndUnstashesTest", 4),
    ("persistAllNestedPersistTest", 5),
    ("rejectedNestedPersistTest", 5),
    ("batchPendingIsReachedTest", 4),
    ("userStashBeforeInternalStashTest", 8),
    ("internalStashKeepsOrderTest", 6),
    ("asyncAndDeferTest", 7),
    ("failingHandlerRestartsTest", 6),
    ("panickingAsyncHandlerIsResumedTest", 6),
    ("panickingDeferHandlerIsResumedTest", 6),
    ("panickingCommandIsResumedTest", 6),
    ("stashInHandlerIsRefusedTest", 4),
    ("rejectedWriteTest", 5),
    ("overflowTest", 7),
    ("userStashOverflowRestartsTest", 6),
    ("nestedPersistKeepsStashingTest", 6),
    ("deleteMessagesTest", 7),
    ("deleteWaitsForPersistTest", 4),
    ("deleteWhileReplayingTest", 9),
    ("deleteAtRecoveryCompletedTest", 9),
    ("deleteAllDuringRecoveryTest", 8),
    ("fullStashLosesTheReplyOfARecoveryTest", 9),
    ("twoEventsToReplayIsReachedTest", 6),
    ("deliverUntilConfirmedTest", 8),
    ("tickWhilePersistingTest", 4),
    ("restoreWithRunningTimerTest", 4),
    ("restoreWaitsForATimerTest", 7),
    ("restartForgetsDeliveriesTest", 6),
  ];
  replay_mbt(SPEC, &runs, ContractDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn classic_eventsourced_rejects_each_broken_model() {
  let mutants = [
    Mutant {
      name: "BugPersistAllClonesHandler",
      run: "persistAllSharedHandlerOrderAndStashingTest",
      edits: &[("val count = front.invocations + 1", "val count = 1")],
      violates: ("sharedBatchHandlerCountsMonotonically", "nextEvent"),
      diverges: "persistAllSharedHandlerOrderAndStashingTest step 3 AnswerWrite.log: expected [111,121,131,2,102], got [111,122,133,2,102]",
    },
    Mutant {
      name: "BugPersistAllCountsOneStashing",
      run: "persistAllSharedHandlerOrderAndStashingTest",
      edits: &[("a.pendingStashing + BATCH_SIZE", "a.pendingStashing + 1")],
      violates: ("commandsRunInArrivalOrder", "receive"),
      diverges: "persistAllSharedHandlerOrderAndStashingTest step 3 AnswerWrite.log: expected [111,102,122,133,2], got [111,122,133,2,102]",
    },
    Mutant {
      name: "BugPersistAllEmptyRunsHandler",
      run: "persistAllEmptyNoOpTest",
      edits: &[(
        "{ ...a, emptyBatchIds: a.emptyBatchIds.union(Set(entry.id)) }",
        "{ ...note(a, entry.id), emptyBatchIds: a.emptyBatchIds.union(Set(entry.id)) }",
      )],
      violates: ("emptyBatchNeverRunsHandler", "receive"),
      diverges: "persistAllEmptyNoOpTest step 2 Send.log: expected [1,101,2], got [1,101]",
    },
    Mutant {
      name: "BugUserStashBehindInternalStash",
      run: "userStashBeforeInternalStashTest",
      edits: &[(
        "internalStash: a.userStash.concat(a.internalStash),",
        "internalStash: a.internalStash.concat(a.userStash),",
      )],
      violates: ("unstashedRunFirst", "nextCommand"),
      diverges: "userStashBeforeInternalStashTest step 7 AnswerWrite.log: expected [3,4,5,105,1,2], got [3,4,1,2,5,105]",
    },
    Mutant {
      name: "BugInternalStashIsReversed",
      run: "internalStashKeepsOrderTest",
      edits: &[(
        "mode: if (left > 0) a.mode else ProcessingCommands,",
        "mode: if (left > 0) a.mode else ProcessingCommands, internalStash: if (left > 0) a.internalStash else a.internalStash.foldl([], (acc, message) => [message].concat(acc)),",
      )],
      violates: ("commandsRunInArrivalOrder", "nextEvent"),
      diverges: "internalStashKeepsOrderTest step 4 AnswerWrite.log: expected [1,3,103], got [1]",
    },
    Mutant {
      name: "BugHandlerStashesTheJournalResponse",
      run: "stashInHandlerIsRefusedTest",
      edits: &[(
        "note(a, -entry.id)",
        "{ ...a, userStash: a.userStash.append(envelope(Command, entry)) }",
      )],
      violates: ("onlyCommandsAreStashed", "nextEvent"),
      diverges: "stashInHandlerIsRefusedTest step 2 AnswerWrite.log: expected [], got [-1]",
    },
    Mutant {
      name: "BugPanickedAsyncHandlerKeepsItsInvocation",
      run: "panickingAsyncHandlerIsResumedTest",
      edits: &[(
        "    complete(answered)",
        "    if (accepted and Set(AsyncPanic, DeferPanic).contains(kind)) answered else complete(answered)",
      )],
      violates: ("handledInvocationsAreGone", "nextEvent"),
      diverges: "panickingAsyncHandlerIsResumedTest step 5 Send.log: expected [1,2,103,3], got [1,2,3,103]",
    },
    Mutant {
      name: "BugPanickedDeferHandlerKeepsItsInvocation",
      run: "panickingDeferHandlerIsResumedTest",
      edits: &[(
        "    complete(answered)",
        "    if (accepted and Set(AsyncPanic, DeferPanic).contains(kind)) answered else complete(answered)",
      )],
      violates: ("handledInvocationsAreGone", "nextEvent"),
      diverges: "panickingDeferHandlerIsResumedTest step 5 AnswerWrite.log: expected [102,1,2], got [102,1,2,3,103,4,104]",
    },
    Mutant {
      name: "BugPanickedCommandKeepsTheStash",
      run: "panickingCommandIsResumedTest",
      edits: &[(
        "else unstash(flushed, panicsAtOnce or",
        "else if (panicsAtOnce) flushed else unstash(flushed, panicsAtOnce or",
      )],
      violates: ("stashedCommandsRun", "nextCommand"),
      diverges: "panickingCommandIsResumedTest step 5 AnswerWrite.log: expected [1,2], got [1,2,3,103,4,104]",
    },
    Mutant {
      name: "BugRejectedWriteRunsItsHandler",
      run: "rejectedWriteTest",
      edits: &[(
        "{ ...numbered, rejected:",
        "{ ...runHandler(called, entry, kind), rejected:",
      )],
      violates: ("rejectedHandlersNeverRun", "nextRejected"),
      diverges: "rejectedWriteTest step 3 AnswerWrite.log: expected [1], got []",
    },
    Mutant {
      name: "BugInternalStashIgnoresItsCapacity",
      run: "overflowTest",
      edits: &[(
        "if (a.internalStash.length() < a.capacity)",
        "if (a.internalStash.length() <= a.capacity)",
      )],
      violates: ("internalStashIsBounded", "receive"),
      diverges: "overflowTest step 5 Send.overflowed: expected 0, got 1",
    },
    Mutant {
      name: "BugUserStashIgnoresItsCapacity",
      run: "userStashOverflowRestartsTest",
      edits: &[("a.userStash.length() >= a.capacity", "a.userStash.length() > a.capacity")],
      violates: ("userStashIsBounded", "nextCommand"),
      diverges: "userStashOverflowRestartsTest step 4 Send.log: expected [], got [1,2,3]",
    },
    Mutant {
      name: "BugDeletesBeyondTheLastNumber",
      run: "deleteMessagesTest",
      edits: &[(
        "val allowed = upTo == DELETE_ALL or upTo <= a.lastSequenceNr",
        "val allowed = true",
      )],
      violates: ("deletionsStayInRange", "receive"),
      diverges: "deleteMessagesTest step 2 Send.deleted: expected [1], got []",
    },
    Mutant {
      name: "BugRefusesToDeleteAll",
      run: "deleteMessagesTest",
      edits: &[(
        "val allowed = upTo == DELETE_ALL or upTo <= a.lastSequenceNr",
        "val allowed = upTo <= a.lastSequenceNr",
      )],
      violates: ("deletingAllIsNeverRefused", "nextCommand"),
      diverges: "deleteMessagesTest step 6 Send.deleted: expected [1], got [1,999]",
    },
    Mutant {
      name: "BugReplayMayDeleteWhatTheJournalHas",
      run: "deleteWhileReplayingTest",
      edits: &[(
        "val allowed = upTo == DELETE_ALL or upTo <= a.lastSequenceNr",
        "val allowed = upTo == DELETE_ALL or upTo <= a.lastSequenceNr or (a.mode == Recovering and upTo <= a.stored)",
      )],
      violates: ("deletionsStayInRange", "nextReplayed"),
      diverges: "deleteWhileReplayingTest step 8 EndReplay.deleted: expected [2,2], got [2]",
    },
    Mutant {
      name: "BugRecoveryHandsOverTheReply",
      run: "deleteWhileReplayingTest",
      edits: &[(
        "panicsAtOnce) else stashInternally(a, message)",
        "panicsAtOnce) else if (a.mode == Recovering and isReply(entry)) receiveReply(a, entry) else stashInternally(a, message)",
      )],
      violates: ("repliesFollowTheRecovery", "nextCommand"),
      diverges: "deleteWhileReplayingTest step 6 ReplayEvent.refused: expected [2], got []",
    },
    Mutant {
      name: "BugRecoveryKeepsTheReplayedNumber",
      run: "deleteAtRecoveryCompletedTest",
      edits: &[(
        "sequenceNr: a.stored, lastSequenceNr: a.stored }",
        "sequenceNr: a.stored }",
      )],
      violates: ("commandsFollowTheRecovery", "replayEnded"),
      diverges: "deleteAtRecoveryCompletedTest step 8 EndReplay.deleted: expected [1,1], got [1,2]",
    },
    Mutant {
      name: "BugConfirmKeepsTheDelivery",
      run: "deliverUntilConfirmedTest",
      edits: &[(
        "unconfirmed: left,",
        "unconfirmed: a.unconfirmed,",
      )],
      violates: ("confirmedAreForgotten", "receive"),
      diverges: "deliverUntilConfirmedTest step 4 Send.unconfirmed: expected [1,2], got [2]",
    },
    Mutant {
      name: "BugLastConfirmKeepsTheTimer",
      run: "restoreWaitsForATimerTest",
      edits: &[(
        "redelivering: a.redelivering and left.length() > 0,",
        "redelivering: a.redelivering,",
      )],
      violates: ("timerNeedsADelivery", "receive"),
      diverges: "restoreWaitsForATimerTest step 4 Tick.delivered: expected [1,50], got [1]",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, ContractDriver::default);
}
