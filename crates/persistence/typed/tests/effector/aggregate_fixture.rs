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

//! An aggregate with move-only values, over a journal that answers when a test tells it to.

use std::{
  cell::Cell,
  fmt,
  future::{poll_fn, ready, Future, Ready},
  marker::PhantomData,
  num::NonZeroU64,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Poll, Waker},
};

use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
  eventstream::{DeadLetter, Dropped, EventStream, UnhandledMessage},
  stash::StashBuffer,
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult},
  PersistencePluginId,
};
use fraktor_persistence_testkit::memory::InMemoryPluginRegistry;
use fraktor_persistence_typed::{EffectorError, EventAdapter, EventSourcedEffector, EventSourcedEffectorConfig};
use fraktor_testkit_typed::actor_test_kit::{ActorTestKit, TestKitCommand};
use serde::{Deserialize, Serialize};

use crate::threadless_boundary::ThreadlessBoundary;

/// Makes a value neither `Clone` nor `Sync`.
pub(crate) type MoveOnly = PhantomData<Cell<()>>;

pub(crate) struct Event(pub(crate) u64, pub(crate) MoveOnly);

pub(crate) struct State(pub(crate) Vec<u64>, pub(crate) MoveOnly);

/// A command that is not `Sync`. It is `Clone` only because a [`StashBuffer`] asks for that.
#[derive(Clone)]
pub(crate) struct Command {
  pub(crate) kind: Kind,
  pub(crate) id: u64,
  /// The marks of the unstashes whose `wrap` it passed through.
  marks: Vec<&'static str>,
  not_sync: MoveOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
  Read,
  Persist,
  Chain,
  Batch,
  Empty,
  PersistTwice,
  PersistThenEmpty,
  /// Persists, and fails in the callback with [`Resumable`].
  PersistThenFail,
  /// Persists, and goes on inside [`supervised`].
  PersistSupervised,
  /// Fails with [`Restartable`] or [`Resumable`].
  FailRestart,
  FailResume,
  Panic,
  Stop,
  Crash,
  /// Go to the stash of the aggregate, and come back as a `Read` or a `Persist`.
  StashRead,
  StashPersist,
  /// Goes to the stash again whenever it is handled.
  StashAgain,
  /// Go to the stash, and come back as an `UnstashAll` or an `UnstashOne`.
  StashUnstash,
  StashUnstashOne,
  /// Goes to the stash, and comes back as a `FailResume`.
  StashFail,
  UnstashAll,
  UnstashOne,
  UnstashTwo,
}

impl Command {
  pub(crate) const fn new(kind: Kind, id: u64) -> Self {
    Self { kind, id, marks: Vec::new(), not_sync: PhantomData }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct Entry {
  pub(crate) what: String,
  pub(crate) id: u64,
}

/// What an aggregate did, and the state that its last handled command saw.
#[derive(Default)]
pub(crate) struct Notes {
  pub(crate) entries: Mutex<Vec<Entry>>,
  pub(crate) held: Mutex<Vec<u64>>,
}

pub(crate) type Log = Arc<Notes>;

pub(crate) fn note(log: &Log, what: &str, id: u64) {
  log.entries.lock().expect("log").push(Entry { what: what.into(), id });
}

/// What the aggregate does when an actor that it watches stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reaction {
  /// Notes it.
  Note,
  /// Notes it, and goes on with a behavior that notes each command as `next handled`.
  Switch,
  /// Notes it, and returns `stopped`.
  Stop,
  /// Notes it, and fails.
  Crash,
  /// Leaves the signal unhandled.
  Ignore,
}

pub(crate) type Watched = Arc<Vec<(ActorRef<()>, Reaction)>>;

/// What every behavior of the aggregate uses.
#[derive(Clone)]
pub(crate) struct Tools {
  effector: EventSourcedEffector<State, Event, Command>,
  log: Log,
  watched: Watched,
  handled: &'static str,
  stash: StashBuffer<Command>,
}

impl Tools {
  pub(crate) fn new(effector: EventSourcedEffector<State, Event, Command>, log: Log, watched: Watched) -> Self {
    Self { effector, log, watched, handled: "handled", stash: StashBuffer::new(8) }
  }

  fn react(&self, state: &[u64], signal: &Signal) -> Result<Behavior<Command>, ActorError> {
    let Some(terminated) = signal.terminated() else { return Ok(Behaviors::unhandled()) };
    let of = |(actor, _): &&(ActorRef<()>, Reaction)| terminated.actor_ref() == actor;
    Ok(match self.watched.iter().find(of) {
      | Some((_, Reaction::Note)) => {
        note(&self.log, "noted", 0);
        Behaviors::same()
      },
      | Some((_, Reaction::Switch)) => {
        note(&self.log, "switched", 0);
        aggregate(State(state.to_vec(), PhantomData), Self { handled: "next handled", ..self.clone() })
      },
      | Some((_, Reaction::Stop)) => {
        note(&self.log, "stopping", 0);
        Behaviors::stopped()
      },
      | Some((_, Reaction::Crash)) => {
        note(&self.log, "crashing", 0);
        return Err(ActorError::message("a failing signal handler"));
      },
      | Some((_, Reaction::Ignore)) | None => Behaviors::unhandled(),
    })
  }
}

/// Handles commands with `state`, whose next value moves into the next behavior.
pub(crate) fn aggregate(state: State, tools: Tools) -> Behavior<Command> {
  let signal_state = state.0.clone();
  let on_signal = tools.clone();
  Behaviors::try_receive_with_signal(
    move |ctx: &mut dyn ActorContext<Command>, command: Command| handle(ctx, &state.0, &tools, command),
    move |_, signal: &Signal| on_signal.react(&signal_state, signal),
  )
}

fn unstash(
  ctx: &mut dyn ActorContext<Command>,
  tools: &Tools,
  count: usize,
  mark: &'static str,
) -> Result<Behavior<Command>, ActorError> {
  tools.stash.try_unstash(ctx, Behaviors::same(), count, move |mut command| {
    command.marks.push(mark);
    command
  })
}

fn handle(
  ctx: &mut dyn ActorContext<Command>,
  state: &[u64],
  tools: &Tools,
  Command { kind, id, marks, .. }: Command,
) -> Result<Behavior<Command>, ActorError> {
  let stashed_as = match kind {
    | Kind::StashRead => Some(Kind::Read),
    | Kind::StashPersist => Some(Kind::Persist),
    | Kind::StashAgain => Some(Kind::StashAgain),
    | Kind::StashUnstash => Some(Kind::UnstashAll),
    | Kind::StashUnstashOne => Some(Kind::UnstashOne),
    | Kind::StashFail => Some(Kind::FailResume),
    | _ => None,
  };
  let what = match kind {
    | _ if stashed_as.is_some() => "stashed",
    | Kind::UnstashAll => "opened",
    | Kind::UnstashOne | Kind::UnstashTwo => "opened some",
    | _ => match marks.as_slice() {
      | [] => tools.handled,
      | [mark] => mark,
      | _ => "wrapped again",
    },
  };
  note(&tools.log, what, id);
  *tools.log.held.lock().expect("held") = state.to_vec();
  let (effector, next) = (&tools.effector, tools.clone());
  let new_state = State(state.iter().copied().chain([id]).collect(), PhantomData);
  if let Some(kind) = stashed_as {
    tools.stash.stash(Command::new(kind, id));
  }
  match kind {
    | Kind::StashRead
    | Kind::StashPersist
    | Kind::StashAgain
    | Kind::StashUnstash
    | Kind::StashUnstashOne
    | Kind::StashFail => Ok(Behaviors::same()),
    | Kind::UnstashAll => unstash(ctx, tools, tools.stash.size(), "unstashed"),
    | Kind::UnstashTwo => unstash(ctx, tools, 2, "unstashed"),
    | Kind::UnstashOne => unstash(ctx, tools, 1, "unstashed inside"),
    | Kind::Read => Ok(Behaviors::same()),
    | Kind::Stop => Ok(Behaviors::stopped()),
    | Kind::Crash => Err(EffectorError::EventConversion("a failing handler".into()).into()),
    | Kind::Empty | Kind::Batch => {
      let events = if kind == Kind::Empty { vec![] } else { vec![Event(id, PhantomData), Event(id + 1, PhantomData)] };
      effector.persist_events(ctx, events, move |_, events| {
        note(&next.log, "fired", events.len() as u64);
        Ok(Behaviors::same())
      })
    },
    | Kind::PersistThenEmpty => {
      let _first = effector.persist_event(ctx, Event(id, PhantomData), |_, _| Ok(Behaviors::same()))?;
      effector.persist_events(ctx, vec![], move |_, _| {
        note(&next.log, "fired", id);
        Ok(Behaviors::same())
      })
    },
    | Kind::Panic => panic!("a panicking handler"),
    | Kind::FailRestart => Err(ActorError::custom(Restartable)),
    | Kind::FailResume => Err(ActorError::custom(Resumable)),
    | Kind::PersistThenFail => effector.persist_event(ctx, Event(id, PhantomData), move |_, event| {
      note(&next.log, "fired", event.0);
      Err(ActorError::custom(Resumable))
    }),
    | Kind::PersistSupervised => effector.persist_event(ctx, Event(id, PhantomData), move |_, event| {
      note(&next.log, "fired", event.0);
      Ok(supervised(aggregate(new_state, next)))
    }),
    | Kind::PersistTwice => {
      let _first = effector.persist_event(ctx, Event(id, PhantomData), |_, _| Ok(Behaviors::same()))?;
      effector.persist_event(ctx, Event(id, PhantomData), |_, _| Ok(Behaviors::same()))
    },
    | Kind::Persist => effector.persist_event(ctx, Event(id, PhantomData), move |_, event| {
      note(&next.log, "fired", event.0);
      Ok(aggregate(new_state, next))
    }),
    | Kind::Chain => effector.persist_event(ctx, Event(id, PhantomData), move |ctx, event| {
      note(&next.log, "fired", event.0);
      let (second, mut new_state) = (next.clone(), new_state);
      new_state.0.push(event.0);
      next.effector.persist_event(ctx, event, move |_, event| {
        note(&second.log, "fired", event.0);
        Ok(aggregate(new_state, second))
      })
    }),
  }
}

pub(crate) struct IdAdapter;

impl EventAdapter<Event> for IdAdapter {
  fn adapt_to_journal(&self, event: &Event) -> Message {
    Message::new(event.0.to_string())
  }

  fn manifest(&self, _event: &Event) -> String {
    "id".into()
  }

  fn adapt_from_journal(&self, payload: &Message, manifest: &str) -> Result<Vec<Event>, ActorError> {
    assert_eq!(manifest, "id");
    let text = payload.downcast_ref::<String>().ok_or_else(|| ActorError::message("not a string"))?;
    let id = text.parse().map_err(|_| ActorError::message(format!("not an id: {text}")))?;
    Ok(vec![Event(id, PhantomData)])
  }
}

/// How a held journal call ends.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Answer {
  Accept,
  Reject,
  Fail,
  /// Stores the events of a write, and fails all the same.
  FailStored,
  Panic,
}

#[derive(Default)]
struct Held {
  answer: Option<Answer>,
  waker: Option<Waker>,
}

/// Holds the first read of a recovery and every write until [`Self::answer`].
#[derive(Clone, Default)]
pub(crate) struct HeldJournal {
  rows: Arc<Mutex<Vec<JournalRecord>>>,
  held: Arc<Mutex<Held>>,
}

type HeldFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

impl HeldJournal {
  pub(crate) fn answer(&self, answer: Answer) {
    let waker = {
      let mut held = self.held.lock().expect("held");
      held.answer = Some(answer);
      held.waker.take()
    };
    waker.expect("a journal call is waiting").wake();
  }

  /// Returns whether a call waits for [`Self::answer`].
  pub(crate) fn is_waiting(&self) -> bool {
    self.held.lock().expect("held").waker.is_some()
  }

  pub(crate) fn rows(&self) -> Vec<JournalRecord> {
    self.rows.lock().expect("rows").clone()
  }

  /// Counts this journal and its clones, one of them for each store actor that is alive.
  pub(crate) fn handles(&self) -> usize {
    Arc::strong_count(&self.rows)
  }

  pub(crate) fn stored_ids(&self) -> Vec<u64> {
    let id = |row: JournalRecord| String::from_utf8(row.payload).expect("text").parse().expect("an id");
    self.rows().into_iter().map(id).collect()
  }

  fn hold<T>(&self, finish: impl FnOnce(Answer) -> T + Send + 'static) -> HeldFuture<T> {
    let held = Arc::clone(&self.held);
    Box::pin(async move {
      let answer = poll_fn(|cx| {
        let mut held = held.lock().expect("held");
        match held.answer.take() {
          | Some(answer) => Poll::Ready(answer),
          | None => {
            held.waker = Some(cx.waker().clone());
            Poll::Pending
          },
        }
      });
      finish(answer.await)
    })
  }
}

impl JournalPort for HeldJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = HeldFuture<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type WriteFuture<'a> = HeldFuture<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let rows = Arc::clone(&self.rows);
    self.hold(move |answer| match answer {
      | Answer::Accept => {
        let records = batches.into_iter().map(|batch| {
          rows.lock().expect("rows").extend(batch.into_records());
          Ok(())
        });
        Ok(records.collect())
      },
      | Answer::Reject => Ok(vec![Err(JournalError::Rejected("refused".into()))]),
      | Answer::Fail => Err(JournalError::IoFailure("disk".into())),
      | Answer::FailStored => {
        rows.lock().expect("rows").extend(batches.into_iter().flat_map(JournalWriteBatch::into_records));
        Err(JournalError::IoFailure("the answer was lost".into()))
      },
      | Answer::Panic => panic!("the journal crashed"),
    })
  }

  fn replay_messages<'a>(
    &'a self,
    _: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let in_range = |row: &JournalRecord| (from_sequence_nr..=to_sequence_nr).contains(&row.sequence_nr);
    ready(self.rows().into_iter().filter(in_range).take(max as usize).try_for_each(recovery_callback))
  }

  fn delete_messages_to<'a>(&'a self, _: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn read_highest_sequence_nr<'a>(&'a self, _: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    let highest = self.rows().last().map_or(0, |row| row.sequence_nr);
    self.hold(move |answer| match answer {
      | Answer::Accept => Ok(highest),
      | _ => Err(JournalError::IoFailure("disk".into())),
    })
  }
}

/// The aggregate's configuration over `journal`, with room for three waiting commands.
pub(crate) fn config(journal: &HeldJournal) -> EventSourcedEffectorConfig<State, Event> {
  let journal = journal.clone();
  let plugins = move || {
    let id = PersistencePluginId::new("held").expect("a plugin id");
    let mut registry = InMemoryPluginRegistry::new();
    registry.register_journal(id.clone(), journal.clone());
    registry.set_default_journal(id);
    registry
  };
  let apply = |mut state: State, event: &Event| {
    state.0.push(event.0);
    state
  };
  EventSourcedEffectorConfig::new("orders", || State(Vec::new(), PhantomData), apply, IdAdapter, plugins)
    .with_stash_capacity(NonZeroU64::new(3).expect("not zero"))
}

/// Starts one actor for each of `reactions`. It stops at the first message.
pub(crate) fn start_watched(kit: &ActorTestKit, reactions: &[Reaction]) -> Watched {
  let start = |reaction: &Reaction| (kit.spawn(Behaviors::receive_message(|()| Behaviors::stopped())), *reaction);
  Arc::new(reactions.iter().map(start).collect())
}

/// A failure that [`supervised`] answers with a restart.
#[derive(Debug)]
pub(crate) struct Restartable;

impl fmt::Display for Restartable {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a restartable failure")
  }
}

/// A failure that [`supervised`] answers by resuming.
#[derive(Debug)]
pub(crate) struct Resumable;

impl fmt::Display for Resumable {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a resumable failure")
  }
}

/// Puts a supervisor that restarts and one that resumes around `aggregate`. The restart keeps the
/// children, among them the hidden store actor, so nothing else would end the aggregate.
pub(crate) fn supervised(aggregate: Behavior<Command>) -> Behavior<Command> {
  let restarting: Behavior<Command> =
    Behaviors::supervise(aggregate).on_failure::<Restartable>(SupervisorStrategy::restart().with_stop_children(false));
  Behaviors::supervise(restarting).on_failure::<Resumable>(SupervisorStrategy::resume())
}

/// Wraps a behavior of an aggregate.
pub(crate) type Wrap = fn(Behavior<Command>) -> Behavior<Command>;

pub(crate) fn plain(aggregate: Behavior<Command>) -> Behavior<Command> {
  aggregate
}

pub(crate) fn resuming(aggregate: Behavior<Command>) -> Behavior<Command> {
  Behaviors::supervise(aggregate).on_failure_any(SupervisorStrategy::resume())
}

pub(crate) fn stopping(aggregate: Behavior<Command>) -> Behavior<Command> {
  Behaviors::supervise(aggregate).on_failure_any(SupervisorStrategy::stop())
}

pub(crate) fn restarting(aggregate: Behavior<Command>) -> Behavior<Command> {
  Behaviors::supervise(aggregate).on_failure_any(SupervisorStrategy::restart())
}

/// Returns the behavior that recovers from `journal`, logs each recovered id, watches `watched`,
/// and handles commands.
pub(crate) fn recovering(journal: &HeldJournal, log: &Log, watched: &Watched) -> Behavior<Command> {
  recovering_in(journal, log, watched, plain)
}

/// Works as [`recovering`], and wraps the first behavior of the aggregate with `wrap`.
pub(crate) fn recovering_in(
  journal: &HeldJournal,
  log: &Log,
  watched: &Watched,
  wrap: impl Fn(Behavior<Command>) -> Behavior<Command> + Send + Sync + 'static,
) -> Behavior<Command> {
  let (log, watched) = (log.clone(), watched.clone());
  EventSourcedEffector::behavior(config(journal), move |ctx, state: State, effector| {
    for id in &state.0 {
      note(&log, "recovered", *id);
    }
    for (actor, _) in watched.iter() {
      ctx.watch(actor);
    }
    Ok(wrap(aggregate(state, Tools::new(effector, log.clone(), watched.clone()))))
  })
}

/// Starts a test kit whose whole system runs on the thread that drives it.
pub(crate) fn single_threaded_kit(name: &str) -> ActorTestKit {
  single_threaded_kit_with(name, ActorSystemSetup::empty())
}

/// Works as [`single_threaded_kit`], with `setup`.
///
/// The dispatcher of an actor polls a piped future on its threads. This system has none, so the
/// future goes on in the next drive, and [`run_until_idle`] also waits for the journal calls.
pub(crate) fn single_threaded_kit_with(name: &str, setup: ActorSystemSetup) -> ActorTestKit {
  let boundary = Arc::new(ThreadlessBoundary::default());
  ActorTestKit::from_system(ActorSystem::with_setup(TestKitCommand::guardian(), name, boundary, setup))
}

/// Runs a system without threads on this one until neither an actor nor a piped future has
/// anything left to do.
pub(crate) fn run_until_idle(kit: &ActorTestKit) {
  let system = kit.system().classic().downgrade();
  while system.run_one() {}
}

pub(crate) type Lost = Arc<Mutex<Vec<&'static str>>>;

/// Records from now on whether each lost command of the aggregate was dropped, a dead letter, or
/// unhandled.
pub(crate) fn lost_commands(kit: &ActorTestKit) -> Lost {
  lost_messages::<Command>(kit)
}

pub(crate) fn lost_messages<M: 'static>(kit: &ActorTestKit) -> Lost {
  let lost = Lost::default();
  let (drops, dead, refused) = (lost.clone(), lost.clone(), lost.clone());
  let on_dropped = kit.spawn(Behaviors::receive_message(move |_: Dropped| {
    drops.lock().expect("lost").push("dropped");
    Behaviors::same()
  }));
  let on_dead_letter = kit.spawn(Behaviors::receive_message(move |letter: DeadLetter| {
    if letter.with_message(|_: &M| ()).is_some() {
      dead.lock().expect("lost").push("dead letter");
    }
    Behaviors::same()
  }));
  let on_unhandled = kit.spawn(Behaviors::receive_message(move |message: UnhandledMessage| {
    if message.with_message(|_: &M| ()).is_some() {
      refused.lock().expect("lost").push("unhandled");
    }
    Behaviors::same()
  }));
  let stream = kit.system().event_stream();
  stream.tell(EventStream::subscribe(on_dropped));
  stream.tell(EventStream::subscribe(on_dead_letter));
  stream.tell(EventStream::subscribe(on_unhandled));
  run_until_idle(kit);
  lost
}

/// An aggregate with a held journal and actors that it watches.
pub(crate) struct Fixture {
  pub(crate) kit: ActorTestKit,
  pub(crate) journal: HeldJournal,
  pub(crate) log: Log,
  pub(crate) watched: Watched,
}

impl Fixture {
  pub(crate) fn new(name: &str) -> Self {
    Self::watching(name, &[])
  }

  pub(crate) fn watching(name: &str, reactions: &[Reaction]) -> Self {
    Self::over(single_threaded_kit(name), reactions)
  }

  pub(crate) fn over(kit: ActorTestKit, reactions: &[Reaction]) -> Self {
    let watched = start_watched(&kit, reactions);
    Self { kit, journal: HeldJournal::default(), log: Log::default(), watched }
  }

  /// Stops the watched actor at `index`.
  pub(crate) fn stop_watched(&self, index: usize) {
    self.watched[index].0.tell(());
    run_until_idle(&self.kit);
  }

  pub(crate) fn has_stopped(&self, aggregate: &ActorRef<Command>) -> bool {
    self.kit.system().classic().is_actor_terminated(&aggregate.to_classic().expect("a classic reference"))
  }

  /// Starts an aggregate that any failure stops, up to its recovery.
  pub(crate) fn spawn_unsupervised(&self) -> ActorRef<Command> {
    let aggregate = self.kit.spawn(recovering(&self.journal, &self.log, &self.watched));
    run_until_idle(&self.kit);
    aggregate
  }

  /// Starts a parent that watches its child, an aggregate with `inside` inside the effector and
  /// `around` around it. Returns the aggregate and what its parent observes.
  pub(crate) fn spawn_child(&self, inside: Wrap, around: Wrap) -> (ActorRef<Command>, Arc<Mutex<Vec<String>>>) {
    let recovering = around(recovering_in(&self.journal, &self.log, &self.watched, inside));
    let (child, observed) = (Arc::new(Mutex::new(None)), Arc::new(Mutex::new(Vec::new())));
    let (started, ends) = (child.clone(), observed.clone());
    let _parent = self.kit.spawn::<()>(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
      let aggregate = ctx.spawn_anonymous(recovering.clone());
      ctx.watch(&aggregate);
      *started.lock().expect("child") = Some(aggregate);
      let ends = ends.clone();
      Behaviors::receive_signal(move |_: &mut dyn ActorContext<()>, signal: &Signal| {
        let end = match signal {
          | Signal::ChildFailed(failed) => {
            format!("failed: {}", failed.cause().message().unwrap_or("without a message"))
          },
          | signal => format!("{signal:?}"),
        };
        ends.lock().expect("ends").push(end);
        Behaviors::same()
      })
    }));
    run_until_idle(&self.kit);
    let aggregate = child.lock().expect("child").take().expect("an aggregate");
    (aggregate, observed)
  }

  /// Starts an aggregate that a failure of its effector restarts, up to its recovery.
  pub(crate) fn spawn(&self) -> ActorRef<Command> {
    let recovering = recovering(&self.journal, &self.log, &self.watched);
    let supervised: Behavior<Command> =
      Behaviors::supervise(recovering).on_failure::<EffectorError>(SupervisorStrategy::restart());
    let aggregate = self.kit.spawn(supervised);
    run_until_idle(&self.kit);
    aggregate
  }

  pub(crate) fn send(&self, aggregate: &ActorRef<Command>, kind: Kind, id: u64) {
    aggregate.tell(Command::new(kind, id));
    run_until_idle(&self.kit);
  }

  pub(crate) fn answer(&self, answer: Answer) {
    self.journal.answer(answer);
    run_until_idle(&self.kit);
  }

  /// The state that the last handled command saw.
  pub(crate) fn held(&self) -> Vec<u64> {
    self.log.held.lock().expect("held").clone()
  }

  /// The entries since the last call, such as `fired 1`.
  pub(crate) fn take_log(&self) -> Vec<String> {
    self.log.entries.lock().expect("log").drain(..).map(|entry| format!("{} {}", entry.what, entry.id)).collect()
  }
}
