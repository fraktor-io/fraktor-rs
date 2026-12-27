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

//! A replay of three events in two batches, whose requester lives below `/system` and so
//! outlasts the user guardian.

use std::{
  num::NonZeroUsize,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dead_letter::{DeadLetter, SuppressedDeadLetter},
    dispatch_settings::{CapacityLimit, DispatchSettings, MailboxDefinition, PushTimeout},
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, PoisonPill, Props, Terminated,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  event::EventClass,
  message::Message,
  pattern::circuit_breaker::CircuitBreakerSettings,
  serialization::SerializationExtension,
  sync::Arc as KernelArc,
};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::{
    protocol::{ReplayBatchResponse, ReplayControl, ReplayMessages, ReplayResponse},
    AsyncWriteJournal, JournalSettings, ReplayFilterSettings,
  },
  replay::ReplayFilterMode,
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult},
  snapshot::SnapshotError,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use super::{
  gated_store::{await_guardian_end, submit, wait, Call, GatedStore, CLEANUP},
  manual_system::{HandClock, ManualBoundary},
};

pub(crate) const LOOKUP: u64 = 1;
pub(crate) const FIRST_BATCH: u64 = 2;
pub(crate) const SECOND_BATCH: u64 = 3;
/// A write that comes too late. No gate of the replay has its number.
const LATE_WRITE: u64 = CLEANUP;
const CALL_TIMEOUT: Duration = Duration::from_secs(10);

/// Parks each call of the replay at the gate with its number.
#[derive(Clone)]
struct ReplayStore {
  gates: GatedStore,
  events: Arc<Mutex<Vec<JournalRecord>>>,
}

fn refused(cause: SnapshotError) -> JournalError {
  JournalError::Unavailable(cause.to_string().into())
}

impl JournalPort for ReplayStore {
  type WriteFuture<'a> = Call<'a, WriteResult>;
  type ReplayFuture<'a> = Call<'a, Result<(), JournalError>>;
  type DeleteFuture<'a> = Call<'a, Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Call<'a, Result<u64, JournalError>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    self.gates.write_messages(batches)
  }

  fn replay_messages<'a>(
    &'a self,
    _: &'a str,
    from: u64,
    to: u64,
    _: u64,
    mut recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    Box::pin(async move {
      self.gates.enter(if from == 1 { FIRST_BATCH } else { SECOND_BATCH }).await.map_err(refused)?;
      let events = self.events.lock().expect("events").clone();
      events.into_iter().filter(|event| (from..=to).contains(&event.sequence_nr)).try_for_each(&mut recovery_callback)
    })
  }

  fn delete_messages_to<'a>(&'a self, _: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    Box::pin(async { Ok(()) })
  }

  fn read_highest_sequence_nr<'a>(&'a self, _: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    Box::pin(async {
      self.gates.enter(LOOKUP).await.map_err(refused)?;
      Ok(3)
    })
  }
}

/// Whether a replay goes no further when nobody takes `message`.
fn ends_a_step(message: &Message) -> bool {
  let batch = message.downcast_ref::<ReplayBatchResponse>().map(|batch| &batch.response);
  let response = batch.or_else(|| message.downcast_ref::<ReplayResponse>());
  response.is_some_and(|response| !matches!(response, ReplayResponse::ReplayedMessage(_)))
}

struct RefusalListener {
  journal: ActorRef,
  tell: Sender<()>,
  end: Sender<ActorRef>,
}

impl Actor for RefusalListener {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let refused = if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      letter.recipient() == &self.journal && !letter.message().is::<Filler>()
    } else {
      let letter = message.downcast_ref::<SuppressedDeadLetter>().map(SuppressedDeadLetter::message);
      if let Some(terminated) = letter.and_then(Message::downcast_ref::<Terminated>) {
        // The test may have ended already.
        self.end.send(terminated.target().clone()).ok();
      }
      letter.is_some_and(ends_a_step)
    };
    if refused {
      // The test may have ended already.
      self.tell.send(()).ok();
    }
    Ok(())
  }
}

/// Lends the test a function reference. What the journal tells it has arrived at once, also
/// when the end of the system stops this actor right after that.
struct Requester {
  lend: Sender<ActorRef>,
  heard: Sender<ReplayResponse>,
  stopped: Sender<()>,
  pause: Pause,
}

/// Where the receiver of the responses waits, and at which event.
type Pause = Arc<Mutex<Option<(u64, Receiver<()>)>>>;

fn hear(heard: &Sender<ReplayResponse>, pause: &Pause, message: &Message) {
  let Some(batch) = message.downcast_ref::<ReplayBatchResponse>() else { return };
  // The test may have ended already.
  heard.send(batch.response.clone()).ok();
  let ReplayResponse::ReplayedMessage(event) = &batch.response else { return };
  let gate = pause.lock().expect("pause").take_if(|(at, _)| *at == event.sequence_nr);
  if let Some((_, gate)) = gate {
    gate.recv_timeout(wait()).expect("the test goes on");
  }
}

impl Actor for Requester {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let heard = Mutex::new(self.heard.clone());
    let pause = Arc::clone(&self.pause);
    let asker = context.add_function_ref(move |_, message| {
      let heard = heard.lock().expect("responses").clone();
      hear(&heard, &pause, &message);
    });
    self.lend.send(asker.as_actor_ref()).expect("the test waits");
    Ok(())
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    hear(&self.heard, &self.pause, &message);
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.stopped.send(()).ok();
    Ok(())
  }
}

struct HoldTurn;
struct Filler;

const DEFAULT_MAILBOX: &str = "pekko.actor.default-mailbox";
const UNBOUNDED_MAILBOX: &str = "pekko.actor.mailbox.unbounded-queue-based";
/// The places of a small default mailbox. A burst of three events and their end fits.
const PLACES: usize = 4;
/// An event of no storage call, which makes its receiver wait.
const HELD_EVENT: u64 = 99;

/// Whose mailbox the test can fill.
#[derive(Clone, Copy, PartialEq)]
enum Small {
  Nobody,
  Journal,
  Children,
  Requester,
}

struct Shape {
  manual: bool,
  filter: ReplayFilterSettings,
  small: Small,
  batch_size: u64,
}

impl Shape {
  fn new(filter: ReplayFilterMode, small: Small) -> Self {
    Self { manual: false, filter: ReplayFilterSettings::new().with_mode(filter), small, batch_size: 2 }
  }
}

pub(crate) struct BatchedReplay {
  system: ActorSystem,
  clock: Option<HandClock>,
  journal: ActorRef,
  requester: ActorRef,
  asker: ActorRef,
  store: GatedStore,
  entries: Receiver<u64>,
  returns: Receiver<u64>,
  heard: Receiver<ReplayResponse>,
  stopped: Receiver<()>,
  /// The children that the journal has in each held turn.
  held: Receiver<Vec<ActorRef>>,
  resume: Sender<()>,
  refusals: Receiver<()>,
  /// The actors of whose end nobody took the notice.
  ends: Receiver<ActorRef>,
  replay_id: u64,
  pause: Pause,
  small: Small,
  paused: Option<Sender<()>>,
}

impl BatchedReplay {
  /// Every turn runs in the calls of the test.
  pub(crate) fn manual() -> Self {
    Self::build(Shape { manual: true, ..Shape::new(ReplayFilterMode::RepairByDiscardOld, Small::Nobody) })
  }

  /// Runs on two threads.
  pub(crate) fn threaded(filter: ReplayFilterMode) -> Self {
    Self::build(Shape::new(filter, Small::Nobody))
  }

  /// Runs on two threads, and the mailbox of the journal has two places.
  pub(crate) fn bounded(filter: ReplayFilterMode) -> Self {
    Self::build(Shape::new(filter, Small::Journal))
  }

  /// Runs on two threads with a small default mailbox, which the relay and the filter have.
  /// The first batch ends the replay when it takes all three events.
  pub(crate) fn small_relay(filter: ReplayFilterMode, batch_size: u64) -> Self {
    Self::build(Shape { batch_size, ..Shape::new(filter, Small::Children) })
  }

  /// The same with a filter that lets an event go as soon as the next one comes.
  pub(crate) fn small_failing_relay() -> Self {
    let shape = Shape::new(ReplayFilterMode::Fail, Small::Children);
    Self::build(Shape { filter: shape.filter.with_window_size(1), ..shape })
  }

  /// Runs on two threads, and the requester is an actor with a small mailbox.
  pub(crate) fn small_requester() -> Self {
    Self::build(Shape::new(ReplayFilterMode::Off, Small::Requester))
  }

  fn build(Shape { manual, filter, small, batch_size }: Shape) -> Self {
    let (started, entries) = channel();
    let (finished, returns) = channel();
    let (hold, held) = channel();
    let (resume, released) = channel::<()>();
    let released = Arc::new(Mutex::new(released));
    let gates = GatedStore::new(started, finished);
    let store = ReplayStore { gates: gates.clone(), events: Arc::default() };
    let events = Arc::clone(&store.events);
    let settings = JournalSettings::new()
      .with_replay_batch_size(batch_size)
      .with_replay_filter(filter)
      .with_circuit_breaker(CircuitBreakerSettings::new(10, CALL_TIMEOUT, Duration::from_secs(30)));
    let plugin = PluginSettings::new(move |_, _| {
      let (store, hold, released) = (store.clone(), hold.clone(), Arc::clone(&released));
      let props = AsyncWriteJournal::props_with_plugin_internal(
        move || store.clone(),
        move |_, context, message| {
          if message.is::<HoldTurn>() {
            hold.send(context.children()).expect("the test waits");
            released.lock().expect("gate").recv_timeout(wait()).expect("the test goes on");
            return Ok(None);
          }
          Ok((!message.is::<Filler>()).then_some(message))
        },
      );
      Ok(props.with_mailbox(if small == Small::Journal { "bounded-capacity:2" } else { UNBOUNDED_MAILBOX }))
    })
    .with_journal(settings);
    let setup = ActorSystemSetup::empty().with_setup(PersistenceSetup::new().with_plugin("journal", plugin));
    let setup = if matches!(small, Small::Children | Small::Requester) {
      let places = MailboxDefinition::new(Some(CapacityLimit::from_count(PLACES)), None);
      let mut mailboxes = DispatchSettings::new();
      mailboxes.define_mailbox(DEFAULT_MAILBOX, places.with_push_timeout(PushTimeout::ZERO));
      setup.with_setup(mailboxes)
    } else {
      setup
    };
    let clock = manual.then(HandClock::default);
    let mut system = if let Some(clock) = &clock {
      let setup = setup.with_setup(ClockSetup::new(Arc::new(clock.clone())));
      ActorSystem::with_setup("BatchedReplay", Arc::new(ManualBoundary::new()), setup)
    } else {
      let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("threads")));
      let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(1));
      let setup = setup.with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
      ActorSystem::with_setup("BatchedReplay", Arc::new(ChannelBoundary::new()), setup)
    };
    let journal = Persistence::get(&system.downgrade()).expect("extension").journal_for("journal").expect("journal");
    *events.lock().expect("events") = Self::events(&system);
    let (refusals, ends) = Self::watch_refusals(&system, &journal);
    let (lend, lent) = channel();
    let (tell, heard) = channel();
    let (stop, stopped) = channel();
    let pause = Pause::default();
    let paused = Arc::clone(&pause);
    let props = Props::new(move || Requester {
      lend: lend.clone(),
      heard: tell.clone(),
      stopped: stop.clone(),
      pause: Arc::clone(&paused),
    });
    let requester = system.downgrade().system_actor_of(props, "requester").expect("requester");
    if manual {
      system.run_until_idle();
    }
    let asker = lent.recv_timeout(wait()).expect("the requester has started");
    let asker = if small == Small::Requester { requester.clone() } else { asker };
    Self {
      system,
      clock,
      journal,
      requester,
      asker,
      store: gates,
      entries,
      returns,
      heard,
      stopped,
      held,
      resume,
      refusals,
      ends,
      replay_id: 0,
      pause,
      small,
      paused: None,
    }
  }

  fn event(sequence_nr: u64) -> PersistentRepr {
    PersistentRepr {
      persistence_id: "entity".into(),
      sequence_nr,
      writer_uuid: "w".into(),
      timestamp_millis: 0,
      manifest: Default::default(),
      tags: Vec::new(),
      deleted: false,
      payload: Message::new(format!("event-{sequence_nr}")),
      sender: None,
    }
  }

  fn events(system: &ActorSystem) -> Vec<JournalRecord> {
    let serialization = system.downgrade().extension(&SerializationExtension).expect("serialization");
    (1..=3).map(|number| Self::event(number).to_journal_record(&serialization).expect("a record")).collect()
  }

  /// Hears of every message that the journal did not take, except the ones that fill its mailbox, and of
  /// every response other than an event and every notice of an end that nobody took.
  fn watch_refusals(system: &ActorSystem, journal: &ActorRef) -> (Receiver<()>, Receiver<ActorRef>) {
    let (tell, refusals) = channel();
    let (end, ends) = channel();
    let journal = journal.clone();
    let props = Props::new(move || RefusalListener { journal: journal.clone(), tell: tell.clone(), end: end.clone() });
    let listener =
      system.downgrade().system_actor_of(props.with_mailbox(UNBOUNDED_MAILBOX), "refusals").expect("listener");
    system.event_stream().subscribe(Some(listener.clone()), EventClass::of::<DeadLetter>());
    system.event_stream().subscribe(Some(listener), EventClass::of::<SuppressedDeadLetter>());
    (refusals, ends)
  }

  /// Lets the turns run when no thread does.
  fn settle(&mut self) {
    if self.clock.is_some() {
      self.system.run_until_idle();
    }
  }

  pub(crate) fn request(&mut self) {
    self.journal.tell(ReplayControl::WithBatching { actor_instance_id: 1 }, self.asker.clone());
    let request = ReplayMessages {
      from_sequence_nr: 1,
      to_sequence_nr: u64::MAX,
      max: u64::MAX,
      persistence_id: "entity".into(),
      persistent_actor: self.asker.clone(),
    };
    self.journal.tell(request, self.asker.clone());
  }

  /// Returns the storage call that is open now, unless none starts.
  pub(crate) fn next_call(&mut self) -> Option<u64> {
    self.settle();
    if self.clock.is_some() {
      self.entries.try_recv().ok()
    } else {
      self.entries.recv_timeout(wait()).ok()
    }
  }

  /// Returns whether one more storage call has started.
  pub(crate) fn has_open_call(&self) -> bool {
    self.entries.try_recv().is_ok()
  }

  pub(crate) fn end_call(&mut self, call: u64, succeeds: bool) {
    if succeeds {
      self.store.release(call, true);
    } else {
      self.store.fail_save(call);
    }
    self.settle();
    assert_eq!(self.returns.recv_timeout(wait()), Ok(call), "storage return");
  }

  pub(crate) fn time_out(&mut self) {
    self.clock.as_ref().expect("a clock that the test moves").pass(CALL_TIMEOUT);
    self.settle();
  }

  /// Reads the responses up to the next one that is no event.
  pub(crate) fn next_answer(&mut self) -> (Vec<u64>, ReplayResponse) {
    self.settle();
    self.answer_within(wait())
  }

  /// Reads the responses that have arrived already.
  pub(crate) fn answer_so_far(&self) -> (Vec<u64>, ReplayResponse) {
    self.answer_within(Duration::ZERO)
  }

  fn answer_within(&self, limit: Duration) -> (Vec<u64>, ReplayResponse) {
    let mut events = Vec::new();
    loop {
      match self.heard.recv_timeout(limit).expect("a response of the journal") {
        | ReplayResponse::ReplayedMessage(event) => events.push(event.sequence_nr),
        | answer => return (events, answer),
      }
    }
  }

  /// Returns the events that came with the end of the batch.
  pub(crate) fn batch_end(&mut self) -> Vec<u64> {
    let (events, answer) = self.next_answer();
    let ReplayResponse::ReplayBatchReady { replay_id } = answer else { panic!("the batch has not ended") };
    self.replay_id = replay_id;
    events
  }

  pub(crate) fn acknowledge(&mut self) {
    self.journal.tell(ReplayControl::BatchAck { replay_id: self.replay_id }, self.asker.clone());
  }

  pub(crate) fn cancel(&mut self) {
    self.journal.tell(ReplayControl::Cancel, self.asker.clone());
  }

  /// Stops the requester and waits until it has stopped.
  pub(crate) fn await_requester_end(&mut self) {
    self.requester.tell(PoisonPill, self.requester.no_sender());
    self.settle();
    self.stopped.recv_timeout(wait()).expect("the requester has stopped");
  }

  pub(crate) fn stop_journal(&mut self) {
    self.journal.tell(PoisonPill, self.journal.no_sender());
  }

  pub(crate) fn has_small_relay(&self) -> bool {
    self.small == Small::Children
  }

  /// Keeps the owner of the small mailbox in a turn that the test ends, and fills its mailbox behind that turn.
  pub(crate) fn hold_full(&mut self) {
    match self.small {
      | Small::Nobody => panic!("no mailbox of this world is small"),
      | Small::Journal => {
        self.hold_turn();
        for _ in 0..2 {
          self.journal.tell(Filler, self.journal.no_sender());
        }
      },
      | Small::Children => {
        let children = self.system.actor_selection_from_string("/system/journal/*");
        let response = ReplayResponse::ReplayedMessage(KernelArc::new(Self::event(HELD_EVENT)));
        self.pause_at(HELD_EVENT);
        children.tell(response, self.journal.no_sender());
        self.await_held_event();
        for _ in 0..PLACES {
          children.tell(Filler, self.journal.no_sender());
        }
      },
      | Small::Requester => {
        let response = ReplayResponse::ReplayedMessage(KernelArc::new(Self::event(HELD_EVENT)));
        self.pause_at(HELD_EVENT);
        self.asker.tell(ReplayBatchResponse { actor_instance_id: 1, response }, self.asker.no_sender());
        self.await_held_event();
        for _ in 0..PLACES {
          self.asker.tell(Filler, self.asker.no_sender());
        }
      },
    }
  }

  fn await_held_event(&self) {
    while !matches!(self.heard.recv_timeout(wait()).expect("the held event"),
      ReplayResponse::ReplayedMessage(event) if event.sequence_nr == HELD_EVENT)
    {}
  }

  /// Waits until the full mailbox has refused a message that the replay needs.
  pub(crate) fn await_refusal(&self) {
    self.refusals.recv_timeout(wait()).expect("the full mailbox refused the message");
  }

  fn hold_turn(&self) -> Vec<ActorRef> {
    self.journal.tell(HoldTurn, self.journal.no_sender());
    self.held.recv_timeout(wait()).expect("the journal is in its turn")
  }

  /// Waits until the paused relay has the end of the replay in its mailbox. The last event is in that
  /// mailbox before, so what is there counts only after the relay has taken the event and waits.
  pub(crate) fn await_end_at_relay(&mut self) {
    let limit = Instant::now() + wait();
    loop {
      let children = self.hold_turn();
      self.go_on();
      let relay_waits = self.pause.lock().expect("pause").is_none();
      if relay_waits && children.iter().any(ActorRef::has_mailbox_messages) {
        return;
      }
      assert!(Instant::now() < limit, "the relay has not got the end of the replay");
    }
  }

  /// Keeps the journal in turns whose mailbox is full from the first to the last. The journal looks
  /// for the end of an actor between two turns, so `await_refused_end` can wait for that.
  pub(crate) fn hold_every_turn(&self) {
    self.hold_turn();
    for _ in 0..2 {
      self.journal.tell(HoldTurn, self.journal.no_sender());
    }
  }

  /// Lets one held turn after the other end until the full mailbox has refused the notice that an
  /// actor has ended. Returns whether that was the requester, and lets the journal go on.
  pub(crate) fn await_refused_end(&mut self) -> bool {
    let limit = Instant::now() + wait();
    let pause = TestTimeFactor::from_env().dilated(Duration::from_millis(5));
    let ended = loop {
      self.go_on();
      self.held.recv_timeout(wait()).expect("the next held turn");
      if let Ok(ended) = self.ends.recv_timeout(pause) {
        break ended;
      }
      assert!(Instant::now() < limit, "the full mailbox refused no notice of an end");
      self.journal.tell(HoldTurn, self.journal.no_sender());
    };
    self.go_on();
    self.held.recv_timeout(wait()).expect("the last held turn");
    self.go_on();
    ended == self.asker
  }

  /// Ends the turn that `hold_full` has begun.
  pub(crate) fn go_on(&mut self) {
    let gate = self.paused.take();
    gate.as_ref().unwrap_or(&self.resume).send(()).expect("the actor waits");
  }

  fn pause_at(&mut self, sequence_nr: u64) {
    let (go_on, gate) = channel();
    *self.pause.lock().expect("pause") = Some((sequence_nr, gate));
    self.paused = Some(go_on);
  }

  /// Makes the relay wait with the last event, so that the end of the replay is queued behind it.
  pub(crate) fn pause_at_last_event(&mut self) -> Sender<()> {
    self.pause_at(3);
    self.paused.take().expect("the relay waits")
  }

  /// Tells the journal that a new incarnation of the requester wants a replay.
  pub(crate) fn ask_again(&mut self) {
    self.request();
  }

  pub(crate) fn begin_shutdown(&self) {
    drop(self.system.terminate());
  }

  /// Ends the user guardian while the replay is open.
  pub(crate) fn begin_termination(&mut self) {
    self.begin_shutdown();
    self.settle();
    await_guardian_end(&self.system);
    assert!(!self.terminated_early(), "the system ended before the replay");
  }

  /// Gives the system time to end, which it must not do yet.
  pub(crate) fn terminated_early(&mut self) -> bool {
    self.settle();
    let pause = TestTimeFactor::from_env().dilated(Duration::from_millis(150));
    let limit = if self.clock.is_some() { Duration::ZERO } else { pause };
    self.system.when_terminated().try_await_result(limit).is_ok()
  }

  /// Returns whether a new write still reaches the storage.
  pub(crate) fn admits_late_write(&mut self) -> bool {
    submit(&self.journal, LATE_WRITE, false);
    self.settle();
    self.entries.try_recv().is_ok()
  }

  pub(crate) fn terminated(&mut self) -> bool {
    self.settle();
    let limit = if self.clock.is_some() { Duration::ZERO } else { wait() };
    self.system.when_terminated().try_await_result(limit).is_ok()
  }
}

impl Drop for BatchedReplay {
  fn drop(&mut self) {
    // A replay can stop at the first divergence with a call still parked.
    if !self.system.when_terminated().is_completed() {
      for call in [LOOKUP, FIRST_BATCH, SECOND_BATCH, LATE_WRITE] {
        self.store.release(call, true);
      }
      drop(self.system.terminate());
      self.settle();
    }
  }
}
