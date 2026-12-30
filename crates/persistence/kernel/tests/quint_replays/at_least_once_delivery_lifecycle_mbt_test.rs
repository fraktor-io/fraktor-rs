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

//! Replays `at_least_once_delivery_lifecycle_contract.qnt` against a real
//! [`EventsourcedActor`] hosted in an [`ActorSystem`] wired to `/system/recoveryPermitter`
//! and [`AsyncWriteJournal`] (#2499).

use std::{
  collections::{BTreeMap, VecDeque},
  future::{ready, Future, Ready},
  mem,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex, OnceLock,
  },
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    error::IllegalStateError,
    setup::{ActorSystemSetup, ClockSetup},
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, Props,
  },
  dispatch::message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue},
  executor::ShardBoundary,
  message::{Envelope, Message},
  sync::Arc as KernelArc,
};
use fraktor_actor_port::{supervision::FailureCatcher, sync::LockFactory, Clock};
use fraktor_persistence_kernel::{
  classic::{
    AtLeastOnceDeliveryConfig, CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext,
    RecoveryEvent, UnconfirmedWarning,
  },
  extension::{PersistenceSetup, PluginSettings},
  journal::{AsyncWriteJournal, JournalSettings, ReplayFilterSettings},
  replay::ReplayFilterMode,
};
use fraktor_persistence_port::journal::{
  JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/at_least_once_delivery_lifecycle_contract.qnt";
const JOURNAL: &str = "controlled-replay-journal";
const REDELIVER_INTERVAL: Duration = Duration::from_millis(100);
const HALF_INTERVAL: Duration = Duration::from_millis(50);
const WARN_AFTER: u64 = 2;
const BURST_LIMIT: u64 = 2;
const MAX_UNCONFIRMED: u64 = 3;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Obs {
  phase: String,
  unconfirmed: Vec<i64>,
  sent: Vec<i64>,
  sent_before_recovery_completed: Vec<i64>,
  warnings: Vec<Vec<i64>>,
  restarts: i64,
  recovery_completed_count: i64,
  recovery_failed_count: i64,
}

impl Default for Obs {
  fn default() -> Self {
    Self {
      phase: "Recovering".to_owned(),
      unconfirmed: Vec::new(),
      sent: Vec::new(),
      sent_before_recovery_completed: Vec::new(),
      warnings: Vec::new(),
      restarts: 0,
      recovery_completed_count: 0,
      recovery_failed_count: 0,
    }
  }
}

#[derive(Clone, Default)]
struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
  fn advance(&self, delta: Duration) {
    let nanos = u64::try_from(delta.as_nanos()).expect("small duration");
    self.0.fetch_add(nanos, Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

struct ManualBoundary(ChannelBoundary);

impl ShardBoundary for ManualBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.0.failure_catcher()
  }

  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

  fn close(&self) {
    self.0.close();
  }
}

const HOLDING_MAILBOX: &str = "holding-mailbox";

/// The mailbox of the persistent actor. It keeps back what is sent between [`hold`](Self::hold) and
/// [`stop_holding`](Self::stop_holding) until [`release`](Self::release).
struct HoldingQueue {
  arrived: UnboundedQueue,
  holding: AtomicBool,
  held: Mutex<Vec<ClassifiedEnvelope>>,
}

impl HoldingQueue {
  fn hold(&self) {
    self.held.lock().expect("held envelopes").clear();
    self.holding.store(true, Ordering::SeqCst);
  }

  /// Returns how many envelopes are held.
  fn stop_holding(&self) -> usize {
    self.holding.store(false, Ordering::SeqCst);
    self.held.lock().expect("held envelopes").len()
  }

  /// Queues the held envelopes and returns their number. It does not wake the actor.
  fn release(&self) -> usize {
    let held = mem::take(&mut *self.held.lock().expect("held envelopes"));
    let count = held.len();
    for envelope in held {
      assert!(self.arrived.enqueue_classified(envelope).is_ok(), "the mailbox is open");
    }
    count
  }
}

impl MessageQueue for HoldingQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    if self.holding.load(Ordering::SeqCst) {
      self.held.lock().expect("held envelopes").push(envelope);
      return Ok(());
    }
    self.arrived.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.arrived.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.arrived.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.arrived.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.arrived.drain()
  }

  fn closes_on_drain(&self) -> bool {
    self.arrived.closes_on_drain()
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    self.arrived.enqueue_first(envelopes)
  }
}

/// Makes the one [`HoldingQueue`] of a world.
#[derive(Default)]
struct HoldingMailbox(OnceLock<Arc<HoldingQueue>>);

impl HoldingMailbox {
  fn queue(&self) -> &HoldingQueue {
    self.0.get().expect("the persistent actor has its mailbox")
  }
}

impl MessageQueueFactory for HoldingMailbox {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let queue = self.0.get_or_init(|| {
      Arc::new(HoldingQueue {
        arrived: UnboundedQueue::new(locks),
        holding: AtomicBool::new(false),
        held: Mutex::new(Vec::new()),
      })
    });
    Arc::clone(queue) as Arc<dyn MessageQueue>
  }
}

#[derive(Clone)]
enum OpenReplay {
  Highest(Arc<Mutex<HighestGate>>),
  Records(Arc<Mutex<ReplayGate>>),
}

struct HighestGate {
  outcome: Option<Result<u64, JournalError>>,
  waker: Option<Waker>,
}

struct GatedHighest(Arc<Mutex<HighestGate>>);

impl Future for GatedHighest {
  type Output = Result<u64, JournalError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut gate = self.0.lock().expect("highest gate");
    if let Some(outcome) = gate.outcome.take() {
      return Poll::Ready(outcome);
    }
    gate.waker = Some(cx.waker().clone());
    Poll::Pending
  }
}

struct ReplayGate {
  records: Vec<JournalRecord>,
  callback: Option<RecoveryCallback>,
  emit_records: bool,
  outcome: Option<Result<(), JournalError>>,
  waker: Option<Waker>,
}

struct GatedReplay(Arc<Mutex<ReplayGate>>);

impl Future for GatedReplay {
  type Output = Result<(), JournalError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut gate = self.0.lock().expect("replay gate");
    if gate.emit_records {
      let records = mem::take(&mut gate.records);
      if let Some(callback) = gate.callback.as_mut() {
        for record in records {
          if let Err(err) = callback(record) {
            return Poll::Ready(Err(err));
          }
        }
      }
      gate.emit_records = false;
    }
    if let Some(outcome) = gate.outcome.take() {
      return Poll::Ready(outcome);
    }
    gate.waker = Some(cx.waker().clone());
    Poll::Pending
  }
}

#[derive(Clone, Default)]
struct ControlledReplayJournal {
  records: Arc<Mutex<BTreeMap<String, Vec<JournalRecord>>>>,
  open_replays: Arc<Mutex<VecDeque<OpenReplay>>>,
}

impl ControlledReplayJournal {
  fn emit_all_records(&self) {
    let open = self.open_replays.lock().expect("open replays").front().cloned().expect("an open replay");
    if let OpenReplay::Records(gate) = open {
      let waker = {
        let mut g = gate.lock().expect("replay gate");
        g.emit_records = true;
        g.waker.take()
      };
      if let Some(waker) = waker {
        waker.wake();
      }
    }
  }

  fn finish_replay(&self, outcome: Result<(), JournalError>) {
    let open = self.open_replays.lock().expect("open replays").pop_front().expect("an open replay");
    match open {
      | OpenReplay::Highest(gate) => {
        let waker = {
          let mut g = gate.lock().expect("highest gate");
          g.outcome = Some(outcome.map(|()| 0));
          g.waker.take()
        };
        if let Some(waker) = waker {
          waker.wake();
        }
      },
      | OpenReplay::Records(gate) => {
        let waker = {
          let mut g = gate.lock().expect("replay gate");
          g.outcome = Some(outcome);
          g.waker.take()
        };
        if let Some(waker) = waker {
          waker.wake();
        }
      },
    }
  }
}

impl JournalPort for ControlledReplayJournal {
  type WriteFuture<'a> = Ready<WriteResult>;
  type ReplayFuture<'a> = GatedReplay;
  type HighestSeqNrFuture<'a> = GatedHighest;
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let count = batches.len();
    let mut store = self.records.lock().expect("journal");
    for batch in batches {
      store.entry(batch.persistence_id().to_owned()).or_default().extend(batch.records().iter().cloned());
    }
    ready(Ok((0..count).map(|_| Ok(())).collect()))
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
    let mut matched = Vec::new();
    if let Some(rows) = store.get(persistence_id) {
      let mut emitted = 0_u64;
      for record in rows {
        if record.sequence_nr >= from_sequence_nr && record.sequence_nr <= to_sequence_nr && !record.deleted {
          if emitted >= max {
            break;
          }
          matched.push(record.clone());
          emitted += 1;
        }
      }
    }
    let gate = Arc::new(Mutex::new(ReplayGate {
      records: matched,
      callback: Some(callback),
      emit_records: false,
      outcome: None,
      waker: None,
    }));
    self.open_replays.lock().expect("open replays").push_back(OpenReplay::Records(Arc::clone(&gate)));
    GatedReplay(gate)
  }

  fn read_highest_sequence_nr(&self, persistence_id: &str, from_sequence_nr: u64) -> Self::HighestSeqNrFuture<'_> {
    let store = self.records.lock().expect("journal");
    let highest = store
      .get(persistence_id)
      .and_then(|rows| rows.iter().map(|r| r.sequence_nr).max())
      .unwrap_or(0)
      .max(from_sequence_nr);
    if highest == 0 {
      let gate = Arc::new(Mutex::new(HighestGate { outcome: None, waker: None }));
      self.open_replays.lock().expect("open replays").push_back(OpenReplay::Highest(Arc::clone(&gate)));
      GatedHighest(gate)
    } else {
      GatedHighest(Arc::new(Mutex::new(HighestGate { outcome: Some(Ok(highest)), waker: None })))
    }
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

const EVT_ACCEPTED_REQ: i64 = 0;

#[derive(Clone, Debug)]
enum ActorCmd {
  Deliver,
  ConfirmOldest,
  Boom,
  UserNote(String),
}

#[derive(Clone, Debug)]
struct DeliveredMsg(u64);

#[derive(Clone, Debug)]
struct RecoveryCompletedMarker;

/// Makes the actor look at a released envelope. The recovery stashes it, and the behavior ignores it.
struct WakeUp;

struct DestinationActor {
  obs: Arc<Mutex<Obs>>,
}

impl Actor for DestinationActor {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(DeliveredMsg(id)) = message.downcast_ref::<DeliveredMsg>() {
      self.obs.lock().expect("obs").sent.push(i64::try_from(*id).expect("small delivery id"));
    } else if message.is::<RecoveryCompletedMarker>() {
      let mut obs = self.obs.lock().expect("obs");
      obs.sent_before_recovery_completed = obs.sent.clone();
    }
    Ok(())
  }
}

struct LifecycleBehavior {
  obs: Arc<Mutex<Obs>>,
  notes: Arc<Mutex<Vec<String>>>,
  destination: ActorPath,
}

impl LifecycleBehavior {
  fn sync_unconfirmed_from_command(&self, ctx: &CommandContext<'_, '_, Self>) {
    let snap = ctx.get_delivery_snapshot().expect("delivery enabled");
    let ids = snap.unconfirmed_deliveries.iter().map(|d| i64::try_from(d.delivery_id).expect("small id")).collect();
    self.obs.lock().expect("obs").unconfirmed = ids;
  }

  fn sync_unconfirmed_from_recovery(&self, ctx: &RecoveryContext<'_, '_, Self>) {
    let snap = ctx.get_delivery_snapshot().expect("delivery enabled");
    let ids = snap.unconfirmed_deliveries.iter().map(|d| i64::try_from(d.delivery_id).expect("small id")).collect();
    self.obs.lock().expect("obs").unconfirmed = ids;
  }

  fn on_accepted_persisted(&mut self, ctx: &mut CommandContext<'_, '_, Self>, _evt: Message) -> Result<(), ActorError> {
    ctx
      .deliver(self.destination.clone(), |id| Message::new(DeliveredMsg(id)))
      .map_err(|err| IllegalStateError::new(format!("{err:?}")))?;
    self.sync_unconfirmed_from_command(ctx);
    Ok(())
  }

  #[expect(clippy::unnecessary_wraps, reason = "persist takes a handler returning Result")]
  fn on_confirmed_persisted(
    &mut self,
    ctx: &mut CommandContext<'_, '_, Self>,
    _evt: Message,
  ) -> Result<(), ActorError> {
    self.sync_unconfirmed_from_command(ctx);
    Ok(())
  }
}

impl PersistentActorBehavior for LifecycleBehavior {
  fn persistence_id(&self) -> &str {
    "at-least-once-lifecycle"
  }

  fn at_least_once_delivery_config(&self, defaults: AtLeastOnceDeliveryConfig) -> Option<AtLeastOnceDeliveryConfig> {
    Some(defaults)
  }

  fn receive_recover(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    match event {
      | RecoveryEvent::Event(repr) => {
        if let Some(&evt) = repr.payload.downcast_ref::<i64>() {
          if evt == EVT_ACCEPTED_REQ {
            ctx
              .deliver(self.destination.clone(), |id| Message::new(DeliveredMsg(id)))
              .map_err(|err| IllegalStateError::new(format!("{err:?}")))?;
          } else if let Ok(id) = u64::try_from(evt) {
            ctx.confirm_delivery(id);
          }
          self.sync_unconfirmed_from_recovery(ctx);
        }
      },
      | RecoveryEvent::RecoveryCompleted => {
        assert!(ctx.recovery_finished() && !ctx.recovery_running());
        // Send marker through the same actor_selection path used by AtLeastOnceDelivery.
        // Because complete_recovery ran BEFORE RecoveryCompleted, any overdue replayed deliveries
        // arrive at DestinationActor BEFORE this marker.
        ctx.actor_context().actor_selection(&self.destination).tell(RecoveryCompletedMarker, ctx.self_ref());
        let mut obs = self.obs.lock().expect("obs");
        obs.phase = "Running".to_owned();
        obs.recovery_completed_count += 1;
      },
      | RecoveryEvent::SnapshotOffer(_) => {},
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if let Some(warning) = message.downcast_ref::<UnconfirmedWarning>() {
      let ids: Vec<i64> =
        warning.unconfirmed_deliveries.iter().map(|d| i64::try_from(d.delivery_id).expect("small id")).collect();
      self.obs.lock().expect("obs").warnings.push(ids);
      return Ok(());
    }
    let Some(cmd) = message.downcast_ref::<ActorCmd>().cloned() else {
      return Ok(());
    };
    match cmd {
      | ActorCmd::Deliver => ctx.persist(Message::new(EVT_ACCEPTED_REQ), Self::on_accepted_persisted),
      | ActorCmd::ConfirmOldest => {
        let snap = ctx.get_delivery_snapshot().expect("delivery enabled");
        if let Some(oldest) = snap.unconfirmed_deliveries.first() {
          let id = oldest.delivery_id;
          assert!(ctx.confirm_delivery(id));
          self.sync_unconfirmed_from_command(ctx);
          let encoded = i64::try_from(id).expect("small delivery id");
          ctx.persist(Message::new(encoded), Self::on_confirmed_persisted)?;
        }
        Ok(())
      },
      | ActorCmd::Boom => Err(IllegalStateError::new("boom".to_owned()).into()),
      | ActorCmd::UserNote(note) => {
        self.notes.lock().expect("notes").push(note);
        Ok(())
      },
    }
  }

  fn on_recovery_failure(
    &mut self,
    _: &mut RecoveryContext<'_, '_, Self>,
    _cause: &ActorError,
    _event: Option<&Message>,
  ) {
    let mut obs = self.obs.lock().expect("obs");
    obs.phase = "Stopped".to_owned();
    obs.recovery_failed_count += 1;
  }

  fn post_restart(&mut self, ctx: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let mut obs = self.obs.lock().expect("obs");
    obs.phase = "Recovering".to_owned();
    obs.unconfirmed.clear();
    obs.restarts += 1;
    drop(obs);
    self.pre_start(ctx)
  }

  fn post_stop(&mut self, _ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.obs.lock().expect("obs").phase = "Stopped".to_owned();
    Ok(())
  }
}

struct LifecycleWorld {
  system: ActorSystem,
  actor: ActorRef,
  mailbox: Arc<HoldingMailbox>,
  journal: ControlledReplayJournal,
  clock: ManualClock,
  obs: Arc<Mutex<Obs>>,
  notes: Arc<Mutex<Vec<String>>>,
}

impl LifecycleWorld {
  fn new_with_timeout(recovery_event_timeout: Duration) -> Self {
    let journal = ControlledReplayJournal::default();
    let port = journal.clone();
    let journal_settings = JournalSettings::new()
      .with_replay_batch_size(1)
      .with_replay_filter(ReplayFilterSettings::new().with_mode(ReplayFilterMode::Off))
      .with_recovery_event_timeout(recovery_event_timeout);
    let persistence = PersistenceSetup::new()
      .with_plugin(
        JOURNAL,
        PluginSettings::new(move |_, _| {
          let port = port.clone();
          Ok(AsyncWriteJournal::props(move || port.clone()))
        })
        .with_journal(journal_settings),
      )
      .with_default_journal(JOURNAL)
      .with_at_least_once_delivery(AtLeastOnceDeliveryConfig {
        redeliver_interval: REDELIVER_INTERVAL,
        redelivery_burst_limit: BURST_LIMIT,
        warn_after_number_of_unconfirmed_attempts: WARN_AFTER,
        max_unconfirmed_messages: MAX_UNCONFIRMED,
      });
    let clock = ManualClock::default();
    let mailbox = Arc::new(HoldingMailbox::default());
    let factory: Arc<dyn MessageQueueFactory> = mailbox.clone();
    let mut dispatch = DispatchSettings::new();
    dispatch.set_mailbox_kind(HOLDING_MAILBOX, MailboxKind::Custom(factory, MailboxSemantics::Unbounded));
    let setup = ActorSystemSetup::empty()
      .with_setup(persistence)
      .with_setup(ClockSetup::new(KernelArc::new(clock.clone())))
      .with_setup(dispatch);
    let boundary = Arc::new(ManualBoundary(ChannelBoundary::new()));
    let mut system = ActorSystem::with_setup("AtLeastOnceLifecycle", boundary, setup);
    let obs = Arc::new(Mutex::new(Obs::default()));
    let notes = Arc::new(Mutex::new(Vec::new()));
    let dest_obs = Arc::clone(&obs);
    let destination = system.actor_of(Props::new(move || DestinationActor { obs: Arc::clone(&dest_obs) })).path();
    let actor_obs = Arc::clone(&obs);
    let actor_notes = Arc::clone(&notes);
    let props = EventsourcedActor::props(move || LifecycleBehavior {
      obs: Arc::clone(&actor_obs),
      notes: Arc::clone(&actor_notes),
      destination: destination.clone(),
    });
    let actor = system.actor_of(props.with_mailbox(HOLDING_MAILBOX));
    system.run_until_idle();
    Self { system, actor, mailbox, journal, clock, obs, notes }
  }

  fn new() -> Self {
    Self::new_with_timeout(Duration::from_secs(30))
  }

  fn replay_all(&mut self) {
    self.journal.emit_all_records();
    self.system.run_until_idle();
  }

  fn complete_recovery(&mut self) {
    self.journal.finish_replay(Ok(()));
    self.system.run_until_idle();
  }

  fn fail_recovery(&mut self) {
    self.journal.finish_replay(Err(JournalError::Unavailable("forced failure".into())));
    self.system.run_until_idle();
  }

  fn deliver_command(&mut self) {
    self.actor.tell(ActorCmd::Deliver, self.actor.no_sender());
    self.system.run_until_idle();
  }

  fn confirm_oldest(&mut self) {
    self.actor.tell(ActorCmd::ConfirmOldest, self.actor.no_sender());
    self.system.run_until_idle();
  }

  fn tick(&mut self) {
    self.clock.advance(REDELIVER_INTERVAL);
    self.system.run_until_idle();
  }

  fn advance_clock(&mut self, delta: Duration) {
    self.clock.advance(delta);
    self.system.run_until_idle();
  }

  /// Lets the redelivery timer fire once, if it runs, and keeps its tick from arriving: the tick is
  /// in flight. Returns how many ticks there are.
  fn put_tick_in_flight(&mut self) -> usize {
    self.mailbox.queue().hold();
    self.clock.advance(HALF_INTERVAL);
    self.system.run_until_idle();
    self.mailbox.queue().stop_holding()
  }

  fn in_flight_tick(&mut self) {
    assert_eq!(self.mailbox.queue().release(), 1, "one redelivery tick is in flight");
    self.actor.tell(WakeUp, self.actor.no_sender());
    self.system.run_until_idle();
  }

  fn restart_actor(&mut self) {
    assert!(self.put_tick_in_flight() <= 1, "only the redelivery timer fires before the restart");
    self.actor.tell(ActorCmd::Boom, self.actor.no_sender());
    self.system.run_until_idle();
  }

  fn stop_actor(&mut self) {
    self.system.stop(&self.actor);
    self.system.run_until_idle();
  }

  fn observed(&self) -> Obs {
    self.obs.lock().expect("obs").clone()
  }
}

#[derive(Default)]
struct LifecycleDriver {
  world: Option<LifecycleWorld>,
}

impl LifecycleDriver {
  fn world(&mut self) -> &mut LifecycleWorld {
    self.world.as_mut().expect("initialized")
  }
}

impl ReplayDriver for LifecycleDriver {
  type State = Obs;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["obs"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.world = Some(LifecycleWorld::new()),
      | "ReplayAll" => self.world().replay_all(),
      | "CompleteRecovery" => self.world().complete_recovery(),
      | "FailRecovery" => self.world().fail_recovery(),
      | "DeliverCommand" => self.world().deliver_command(),
      | "ConfirmOldest" => self.world().confirm_oldest(),
      | "Tick" => self.world().tick(),
      | "InFlightTick" => self.world().in_flight_tick(),
      | "RestartActor" => self.world().restart_actor(),
      | "StopActor" => self.world().stop_actor(),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.world.as_ref().map_or_else(Obs::default, LifecycleWorld::observed))
  }
}

impl Driver for LifecycleDriver {
  type State = Obs;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<LifecycleDriver> for Obs {
  fn from_driver(driver: &LifecycleDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
fn timer_ticks_at_half_redeliver_interval_and_stops_on_confirm_restart_and_stop() {
  let mut world = LifecycleWorld::new();
  world.complete_recovery();

  // Empty recovery starts no timer.
  world.advance_clock(REDELIVER_INTERVAL * 3);
  assert_eq!(world.observed().sent, Vec::<i64>::new());

  // First deliver sends immediately and starts the timer at redeliver_interval / 2.
  world.deliver_command();
  assert_eq!(world.observed().sent, [1]);

  // First half-interval tick fires, but delivery is not yet overdue (elapsed = 50ms < 100ms).
  world.advance_clock(HALF_INTERVAL);
  assert_eq!(world.observed().sent, [1]);

  // Second half-interval tick fires at elapsed = 100ms == redeliver_interval -> redelivers!
  world.advance_clock(HALF_INTERVAL);
  assert_eq!(world.observed().sent, [1, 1]);

  // Confirming the last delivery stops the timer.
  world.confirm_oldest();
  world.advance_clock(REDELIVER_INTERVAL * 3);
  assert_eq!(world.observed().sent, [1, 1]);

  // Stop also leaves no active timer.
  world.deliver_command();
  assert_eq!(world.observed().sent, [1, 1, 2]);
  world.stop_actor();
  world.advance_clock(REDELIVER_INTERVAL * 3);
  assert_eq!(world.observed().sent, [1, 1, 2]);
}

#[test]
fn recovery_timeout_does_not_complete_delivery_recovery() {
  let mut world = LifecycleWorld::new_with_timeout(Duration::from_millis(500));
  world.complete_recovery();
  world.deliver_command();
  assert_eq!(world.observed().sent, [1]);

  // Restart and replay event 1, but never finish replay so recovery times out.
  world.restart_actor();
  world.replay_all();
  assert_eq!(world.observed().sent, [1]);
  assert_eq!(world.observed().unconfirmed, [1]);

  // First timeout tick sees event_seen_in_interval == true and clears it;
  // second timeout tick triggers RecoveryTimedOut (`Eventsourced.scala:810-817`).
  world.advance_clock(Duration::from_millis(500));
  world.advance_clock(Duration::from_millis(500));

  let obs = world.observed();
  assert_eq!(obs.phase, "Stopped");
  assert_eq!(obs.recovery_failed_count, 1);
  // complete_recovery was NOT called: delivery 1 was never redelivered.
  assert_eq!(obs.sent, [1]);
  world.advance_clock(REDELIVER_INTERVAL * 3);
  assert_eq!(world.observed().sent, [1]);
}

#[test]
fn in_mailbox_redelivery_tick_during_recovery_is_handled_before_stash() {
  let mut world = LifecycleWorld::new();
  world.complete_recovery();
  world.deliver_command();
  assert_eq!(world.observed().sent, [1]);

  // The timer has sent its tick when the restart cancels it, and the tick has not arrived yet.
  assert_eq!(world.put_tick_in_flight(), 1);
  world.actor.tell(ActorCmd::Boom, world.actor.no_sender());
  world.actor.tell(ActorCmd::UserNote("after-recovery".to_owned()), world.actor.no_sender());
  world.system.run_until_idle();
  world.replay_all();
  assert_eq!(world.observed().phase, "Recovering");
  assert_eq!(world.observed().sent, [1]);

  // The tick redelivers the replayed delivery while the replay is still open. A stashed tick would
  // send nothing before the recovery ends, as the user command shows.
  world.in_flight_tick();
  assert_eq!(world.observed().phase, "Recovering");
  assert_eq!(world.observed().sent, [1, 1]);
  assert!(world.notes.lock().expect("notes").is_empty());

  // The end of the recovery finds nothing overdue, and then runs the stashed user command.
  world.complete_recovery();
  assert_eq!(world.observed().phase, "Running");
  assert_eq!(world.observed().sent, [1, 1]);
  assert_eq!(world.observed().sent_before_recovery_completed, [1, 1]);
  assert_eq!(*world.notes.lock().expect("notes"), vec!["after-recovery".to_owned()]);
}

#[test]
fn unconfirmed_warning_is_received_as_message_to_self_and_resets_on_restart() {
  let mut world = LifecycleWorld::new();
  world.complete_recovery();
  world.deliver_command();
  // attempt 1 -> 2 (no warning yet)
  world.tick();
  assert!(world.observed().warnings.is_empty());
  // attempt 2 -> 3 (emits UnconfirmedWarning([1]) to self!)
  world.tick();
  assert_eq!(world.observed().warnings, vec![vec![1]]);

  // Restart creates a fresh AtLeastOnceDelivery value with attempt count reset.
  world.restart_actor();
  world.replay_all();
  world.complete_recovery();
  assert_eq!(world.observed().warnings, vec![vec![1]]);
  // After restart: complete_recovery sets attempt 0 -> 1; tick 1 sets 1 -> 2 (no warning);
  // tick 2 sets 2 -> 3 (emits a fresh UnconfirmedWarning([1])).
  world.tick();
  assert_eq!(world.observed().warnings, vec![vec![1]]);
  world.tick();
  assert_eq!(world.observed().warnings, vec![vec![1], vec![1]]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn at_least_once_delivery_lifecycle_follows_the_model() {
  let runs = [
    ("happyDeliverAndConfirmTest", 6),
    ("restartRedeliversBeforeRecoveryCompletedTest", 7),
    ("failedRecoveryDoesNotCompleteTest", 6),
    ("unconfirmedWarningTest", 7),
    ("inFlightTickDuringRecoveryTest", 9),
  ];
  replay_mbt(SPEC, &runs, LifecycleDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn at_least_once_delivery_lifecycle_rejects_each_broken_model() {
  let mutants = [
    Mutant {
      name: "BugEndsRecoveryTooLate",
      run: "restartRedeliversBeforeRecoveryCompletedTest",
      edits: &[("val nextSentBefore = res.sent", "val nextSentBefore = obs.sent")],
      violates: ("invRecoveryEndsBeforeRecoveryCompleted", "completeRecovery"),
      diverges: "restartRedeliversBeforeRecoveryCompletedTest step 5 CompleteRecovery.sentBeforeRecoveryCompleted: expected [1], got [1,1]",
    },
    Mutant {
      name: "BugCompletesDeliveryOnFailedRecovery",
      run: "failedRecoveryDoesNotCompleteTest",
      edits: &[
        ("val nextSent = obs.sent", "val nextSent = obs.sent.concat(canonicalSorted(firstOf(unconfirmedIds)))"),
        ("recoveryRunning' = true,\n      timerActive' = false,\n      tickInFlight' = false,\n      nextDeliveryId' = nextDeliveryId,", "recoveryRunning' = false,\n      timerActive' = false,\n      tickInFlight' = false,\n      nextDeliveryId' = nextDeliveryId,"),
      ],
      violates: ("invNoSendOnFailedRecovery", "failRecovery"),
      diverges: "failedRecoveryDoesNotCompleteTest step 5 FailRecovery.sent: expected [1,1], got [1]",
    },
    Mutant {
      name: "BugDropsUnconfirmedWarning",
      run: "unconfirmedWarningTest",
      edits: &[(
        "val nextWarnings = if (warnIds.length() > 0) curWarnings.append(warnIds) else curWarnings",
        "val nextWarnings = curWarnings",
      )],
      violates: ("invWarningsEmittedAtThreshold", "tick"),
      diverges: "unconfirmedWarningTest step 4 Tick.warnings: expected [], got [[1]]",
    },
    Mutant {
      name: "BugRestartKeepsUnconfirmed",
      run: "restartRedeliversBeforeRecoveryCompletedTest",
      edits: &[
        ("        unconfirmed: [],\n        restarts: obs.restarts + 1,", "        unconfirmed: obs.unconfirmed,\n        restarts: obs.restarts + 1,"),
        ("      nextDeliveryId' = 1,\n      unconfirmedIds' = Set(),", "      nextDeliveryId' = 1,\n      unconfirmedIds' = unconfirmedIds,"),
      ],
      violates: ("invRestartClearsUnconfirmed", "restartActor"),
      diverges: "restartRedeliversBeforeRecoveryCompletedTest step 3 RestartActor.unconfirmed: expected [1], got []",
    },
    Mutant {
      name: "BugStashesTheRecoveryTick",
      run: "inFlightTickDuringRecoveryTest",
      edits: &[("val dueInRecovery = unconfirmedIds.intersect(overdue)", "val dueInRecovery = Set()")],
      violates: ("invRecoveryTickRedelivers", "inFlightTick"),
      diverges: "inFlightTickDuringRecoveryTest step 5 InFlightTick.sent: expected [1], got [1,1]",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, LifecycleDriver::default);
}
