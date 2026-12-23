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
  future::{poll_fn, ready, Future, Ready},
  marker::PhantomData,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Poll, Waker},
};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};
use fraktor_actor_typed::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  eventstream::{DeadLetter, Dropped, EventStream},
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, ReplayRead, ReplayResult, WriteResult},
  PersistencePluginId,
};
use fraktor_persistence_testkit::memory::InMemoryPluginRegistry;
use fraktor_persistence_typed::{EffectorError, EventAdapter, EventSourcedEffector, EventSourcedEffectorConfig};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::{Deserialize, Serialize};

/// Makes a value neither `Clone` nor `Sync`.
type MoveOnly = PhantomData<Cell<()>>;

pub(crate) struct Event(pub(crate) u64, pub(crate) MoveOnly);

pub(crate) struct State(pub(crate) Vec<u64>, pub(crate) MoveOnly);

pub(crate) struct Command {
  pub(crate) kind: Kind,
  pub(crate) id: u64,
  only_move: MoveOnly,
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
  Stop,
  Crash,
}

impl Command {
  pub(crate) const fn new(kind: Kind, id: u64) -> Self {
    Self { kind, id, only_move: PhantomData }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct Entry {
  pub(crate) what: String,
  pub(crate) id: u64,
}

pub(crate) type Log = Arc<Mutex<Vec<Entry>>>;

pub(crate) fn note(log: &Log, what: &str, id: u64) {
  log.lock().expect("log").push(Entry { what: what.into(), id });
}

/// Handles commands with `state`, whose next value moves into the next behavior.
pub(crate) fn aggregate(
  state: State,
  effector: EventSourcedEffector<State, Event, Command>,
  log: Log,
) -> Behavior<Command> {
  Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Command>, command: Command| {
    let Command { kind, id, .. } = command;
    note(&log, "handled", id);
    let (next, next_log) = (effector.clone(), log.clone());
    let new_state = State(state.0.iter().copied().chain([id]).collect(), PhantomData);
    match kind {
      | Kind::Read => Ok(Behaviors::same()),
      | Kind::Stop => Ok(Behaviors::stopped()),
      | Kind::Crash => Err(EffectorError::EventConversion("a failing handler".into()).into()),
      | Kind::Empty | Kind::Batch => {
        let events =
          if kind == Kind::Empty { vec![] } else { vec![Event(id, PhantomData), Event(id + 1, PhantomData)] };
        effector.persist_events(ctx, events, move |_, events| {
          note(&next_log, "fired", events.len() as u64);
          Ok(Behaviors::same())
        })
      },
      | Kind::PersistThenEmpty => {
        let _first = effector.persist_event(ctx, Event(id, PhantomData), |_, _| Ok(Behaviors::same()))?;
        effector.persist_events(ctx, vec![], move |_, _| {
          note(&next_log, "fired", id);
          Ok(Behaviors::same())
        })
      },
      | Kind::PersistTwice => {
        let _first = effector.persist_event(ctx, Event(id, PhantomData), |_, _| Ok(Behaviors::same()))?;
        effector.persist_event(ctx, Event(id, PhantomData), |_, _| Ok(Behaviors::same()))
      },
      | Kind::Persist => effector.persist_event(ctx, Event(id, PhantomData), move |_, event| {
        note(&next_log, "fired", event.0);
        Ok(aggregate(new_state, next, next_log))
      }),
      | Kind::Chain => effector.persist_event(ctx, Event(id, PhantomData), move |ctx, event| {
        note(&next_log, "fired", event.0);
        let (second, second_log) = (next.clone(), next_log.clone());
        next.persist_event(ctx, event, move |_, event| {
          note(&second_log, "fired", event.0);
          Ok(aggregate(new_state, second, second_log))
        })
      }),
    }
  })
}

struct IdAdapter;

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
  type ReplayFuture<'a> = Ready<ReplayResult>;
  type WriteFuture<'a> = HeldFuture<WriteResult>;

  fn write_messages(&mut self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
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
      | Answer::Panic => panic!("the journal crashed"),
    })
  }

  fn replay_messages<'a>(&'a self, read: ReplayRead<'a>) -> Self::ReplayFuture<'a> {
    let in_range = |row: &JournalRecord| (read.from_sequence_nr..=read.to_sequence_nr).contains(&row.sequence_nr);
    let rows = self.rows().into_iter().filter(in_range);
    ready(Ok(rows.skip(read.raw_offset as usize).take(read.max as usize).collect()))
  }

  fn delete_messages_to<'a>(&'a mut self, _: &'a str, _: u64) -> Self::DeleteFuture<'a> {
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
    .with_stash_capacity(3)
}

/// Returns the behavior that recovers from `journal`, logs each recovered id, and handles commands.
pub(crate) fn recovering(journal: &HeldJournal, log: &Log) -> Behavior<Command> {
  let log = log.clone();
  EventSourcedEffector::behavior(config(journal), move |_, state: State, effector| {
    for id in &state.0 {
      note(&log, "recovered", *id);
    }
    Ok(aggregate(state, effector, log.clone()))
  })
}

/// Runs the system on this thread until no actor has anything left to do.
pub(crate) fn run_until_idle(kit: &ActorTestKit) {
  let system = kit.system().classic().downgrade();
  while system.run_one() {}
}

pub(crate) type Lost = Arc<Mutex<Vec<&'static str>>>;

/// Records from now on whether each lost command of the aggregate was dropped or a dead letter.
pub(crate) fn lost_commands(kit: &ActorTestKit) -> Lost {
  let lost = Lost::default();
  let (drops, dead) = (lost.clone(), lost.clone());
  let on_dropped = kit.spawn(Behaviors::receive_message(move |_: Dropped| {
    drops.lock().expect("lost").push("dropped");
    Behaviors::same()
  }));
  let on_dead_letter = kit.spawn(Behaviors::receive_message(move |letter: DeadLetter| {
    if letter.with_message(|_: &Command| ()).is_some() {
      dead.lock().expect("lost").push("dead letter");
    }
    Behaviors::same()
  }));
  let stream = kit.system().event_stream();
  stream.tell(EventStream::subscribe(on_dropped));
  stream.tell(EventStream::subscribe(on_dead_letter));
  run_until_idle(kit);
  lost
}
