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

//! Replays the runs of `crates/actor-typed/kernel/specs/impl/event_message_lending_impl.qnt`
//! from `crates/actor-typed/kernel/tests/event_message_lending_traces.json`
//! (written by `python3 scripts/quint_run_fixtures.py event_message_lending`)
//! on real envelopes (#2476).
//!
//! Readers 1 and 2 are threads that lend envelope 0 with
//! [`LentMessage::lend`], as `with_message` does, and stay inside their
//! reading until the replay `finish`es them. Comparisons 3 and 4 are threads
//! that run `envelope 0 == envelope 1` and `envelope 1 == envelope 0`; the
//! message's `PartialEq` waits until the replay `compare`s. Envelope 0 is the
//! first of an array, so it has the lower address, as in the model.
//!
//! The replay reads whether each envelope is lent out from the envelope
//! itself, and what each reader has done from the reader. A real thread runs
//! on as far as it can, so a row from which the model could run on by itself
//! (a waiting reader whose message is back, a comparison whose next envelope
//! is free) is not compared; every other row is compared once the threads
//! have caught up with it, waiting at most the dilated catch-up time.

extern crate std;

use std::{
  boxed::Box,
  env, format,
  panic::{self, AssertUnwindSafe},
  string::{String, ToString},
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Condvar, Mutex,
  },
  thread::{self, JoinHandle},
  time::{Duration, Instant},
  vec,
  vec::Vec,
};

use crate::internal::adapter::{carried::CarriedMessage, carried::CarriedSlot, carried::LentMessage};

const IDLE: i64 = 0;
const WAITING: i64 = 1;
const READING: i64 = 2;
const READ_SOME: i64 = 3;
const READ_NONE: i64 = 4;
const ABORTED: i64 = 5;
const OTHER_TYPE: i64 = 6;

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

/// A message whose equality waits until the replay lets it compare, and
/// then returns or, as a user's `PartialEq` may, panics.
struct Gated {
  open: Arc<(Mutex<Option<bool>>, Condvar)>,
}

impl PartialEq for Gated {
  fn eq(&self, _other: &Self) -> bool {
    let (open, opened) = &*self.open;
    let mut open = open.lock().unwrap();
    while open.is_none() {
      open = opened.wait(open).unwrap();
    }
    if *open == Some(true) {
      drop(open);
      panic::resume_unwind(Box::new("the comparison's PartialEq panics"));
    }
    true
  }
}

/// What a reader thread tells the replay.
enum ReaderEvent {
  /// The reader is about to lend the message.
  Trying,
  Entered,
  Done(i64),
}

/// A started reader that has not yet tried to lend the message.
const STARTING: i64 = -1;
/// An envelope that lost its message, which no model state shows.
const LOST: i64 = 2;

/// How the replay ends a reading.
enum Ending {
  Finish,
  Panic,
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
  holder: Vec<i64>,
  phase: Vec<i64>,
}

#[derive(Debug)]
struct Row {
  action: String,
  empty: bool,
  holder: Vec<i64>,
  phase: Vec<i64>,
  held: Vec<i64>,
}

impl Row {
  fn observed(&self) -> Observed {
    Observed { holder: self.holder.clone(), phase: self.phase.clone() }
  }

  /// Whether a real thread could run on from this row by itself.
  fn runs_on(&self) -> bool {
    let reader_resumes = self.phase.contains(&WAITING) && self.holder[0] == 0;
    let comparison_lends = self.held.iter().any(|held| (0..2).contains(held) && self.holder[*held as usize] == 0);
    reader_resumes || comparison_lends
  }
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  real: Observed,
}

struct Reader {
  events: Receiver<ReaderEvent>,
  finish: Sender<Ending>,
  phase: i64,
  thread: JoinHandle<()>,
}

struct Comparison {
  open: Arc<(Mutex<Option<bool>>, Condvar)>,
  trying: Receiver<()>,
  tried: bool,
  thread: Option<JoinHandle<Option<bool>>>,
}

struct Replay {
  empty: bool,
  envelopes: Arc<[CarriedMessage<Gated>; 2]>,
  gates: [Arc<(Mutex<Option<bool>>, Condvar)>; 2],
  readers: Vec<Option<Reader>>,
  comparisons: Vec<Option<Comparison>>,
}

impl Replay {
  fn new(empty: bool) -> Self {
    let gates = [Arc::new((Mutex::new(None), Condvar::new())), Arc::new((Mutex::new(None), Condvar::new()))];
    let first = if empty { CarriedMessage::empty() } else { CarriedMessage::new(Gated { open: gates[0].clone() }) };
    let envelopes = Arc::new([first, CarriedMessage::new(Gated { open: gates[1].clone() })]);
    Self { empty, envelopes, gates, readers: vec![None, None], comparisons: vec![None, None] }
  }

  /// Whether the envelope is lent out, or `LOST` when it has lost a message
  /// it had; `None` while another thread holds its lock.
  fn lent(&self, envelope: usize) -> Option<i64> {
    let slot = self.envelopes[envelope].slot.try_lock()?;
    Some(match *slot {
      | CarriedSlot::Lent => 1,
      | CarriedSlot::Inside(_) => 0,
      | CarriedSlot::Empty if envelope == 0 && self.empty => 0,
      | CarriedSlot::Empty => LOST,
    })
  }

  /// What the threads show, once every started thread has tried to lend and
  /// no thread holds an envelope's lock.
  fn observe(&mut self) -> Option<Observed> {
    let mut phase = Vec::new();
    for reader in &mut self.readers {
      phase.push(match reader {
        | None => IDLE,
        | Some(reader) => {
          while let Ok(event) = reader.events.try_recv() {
            reader.phase = match event {
              | ReaderEvent::Trying => WAITING,
              | ReaderEvent::Entered => READING,
              | ReaderEvent::Done(phase) => phase,
            };
          }
          reader.phase
        },
      });
    }
    for comparison in self.comparisons.iter_mut().flatten() {
      comparison.tried |= comparison.trying.try_recv().is_ok();
    }
    let all_tried = !phase.contains(&STARTING) && self.comparisons.iter().flatten().all(|comparison| comparison.tried);
    let holder = vec![self.lent(0)?, self.lent(1)?];
    all_tried.then_some(Observed { holder, phase })
  }

  /// Starts a reader that asks for the message's type, or, `other`, for
  /// another type.
  fn start(&mut self, reader: usize, other: bool) {
    let (events_tx, events) = channel();
    let (finish, finish_rx) = channel::<Ending>();
    let envelopes = self.envelopes.clone();
    let thread = thread::spawn(move || {
      events_tx.send(ReaderEvent::Trying).unwrap();
      let reading = panic::catch_unwind(AssertUnwindSafe(|| {
        let lent = if other {
          LentMessage::lend_carrying::<String>(&envelopes[0])
        } else {
          Some(LentMessage::lend(&envelopes[0]))
        };
        let Some(lent) = lent else {
          return OTHER_TYPE;
        };
        if lent.message().is_none() {
          return READ_NONE;
        }
        events_tx.send(ReaderEvent::Entered).unwrap();
        // The replay drops its sender at the end of a run.
        if let Ok(Ending::Panic) = finish_rx.recv() {
          panic::resume_unwind(Box::new("the reader's closure panics"));
        }
        READ_SOME
      }));
      events_tx.send(ReaderEvent::Done(reading.unwrap_or(ABORTED))).unwrap();
    });
    self.readers[reader] = Some(Reader { events, finish, phase: STARTING, thread });
  }

  fn end(&mut self, reader: usize, ending: Ending) {
    let reader = self.readers[reader].as_mut().expect("a started reader");
    reader.finish.send(ending).unwrap();
    // The reading has returned, and its message is back, once it is done; a
    // reading that does not end in time is left to `check`.
    let deadline = Instant::now() + dilated(Duration::from_secs(2));
    while let Ok(event) = reader.events.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
      reader.phase = match event {
        | ReaderEvent::Trying => WAITING,
        | ReaderEvent::Entered => READING,
        | ReaderEvent::Done(phase) => {
          reader.phase = phase;
          break;
        },
      };
    }
  }

  /// Waits, at most the catch-up time, until a reader that asked for another
  /// type has returned.
  fn returned(&mut self, reader: usize) {
    let reader = self.readers[reader].as_mut().expect("a started reader");
    let deadline = Instant::now() + dilated(Duration::from_secs(2));
    while let Ok(event) = reader.events.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
      if let ReaderEvent::Done(phase) = event {
        reader.phase = phase;
        break;
      }
      reader.phase = WAITING;
    }
  }

  fn begin(&mut self, comparison: usize) {
    let envelopes = self.envelopes.clone();
    let (mine, theirs) = if comparison == 0 { (0, 1) } else { (1, 0) };
    let (trying_tx, trying) = channel();
    let thread = thread::spawn(move || {
      trying_tx.send(()).unwrap();
      panic::catch_unwind(AssertUnwindSafe(|| envelopes[mine] == envelopes[theirs])).ok()
    });
    self.comparisons[comparison] =
      Some(Comparison { open: self.gates[mine].clone(), trying, tried: false, thread: Some(thread) });
  }

  /// Lets a comparison compare, or, `panics`, lets its `PartialEq` panic,
  /// and waits until it has put both envelopes back.
  fn compare(&mut self, comparison: usize, panics: bool) {
    let comparison = self.comparisons[comparison].as_mut().expect("a begun comparison");
    open(&comparison.open, panics);
    // A comparison that does not end in time is left to `check`.
    if let Some(thread) = finished(comparison.thread.take().expect("a comparison compares once")) {
      let equal = thread.join().unwrap();
      assert_eq!(equal, if panics { None } else { Some(true) }, "the comparison returns or panics as told");
    }
  }

  fn apply(&mut self, action: &str) {
    let argument = |prefix: &str| -> Option<usize> {
      action.strip_prefix(prefix).and_then(|rest| rest.strip_suffix(')')).map(|n| n.parse().expect("an index"))
    };
    if action.starts_with("initWith(") {
    } else if let Some(r) = argument("start(") {
      self.start(r - 1, false);
    } else if let Some(r) = argument("startOther(") {
      self.start(r - 1, true);
      self.returned(r - 1);
    } else if let Some(r) = argument("finish(") {
      self.end(r - 1, Ending::Finish);
    } else if let Some(r) = argument("abort(") {
      self.end(r - 1, Ending::Panic);
    } else if argument("resume(").is_some() || argument("lendNext(").is_some() {
      // The real thread runs on by itself.
    } else if let Some(c) = argument("begin(") {
      self.begin(c - 3);
    } else if let Some(c) = argument("compare(") {
      self.compare(c - 3, false);
    } else if let Some(c) = argument("compareAbort(") {
      self.compare(c - 3, true);
    } else {
      panic!("unmapped Quint action {action}");
    }
  }

  fn check(&mut self, row: &Row) -> Result<(), Box<Diverged>> {
    if row.runs_on() {
      return Ok(());
    }
    let model = row.observed();
    let deadline = Instant::now() + dilated(Duration::from_secs(2));
    let mut last = None;
    loop {
      if let Some(real) = self.observe() {
        if real == model {
          return Ok(());
        }
        last = Some(real);
      }
      if Instant::now() >= deadline {
        let real = last.unwrap_or(Observed { holder: Vec::new(), phase: Vec::new() });
        return Err(Box::new(Diverged { step: row.action.clone(), model, real }));
      }
      thread::yield_now();
    }
  }

  /// Tells every thread to end and waits, at most the catch-up time for
  /// each, until it has; a thread that cannot end, as one spinning on a
  /// message that never comes back, is left running so that the replay still
  /// reports where it parted.
  fn finish_all(self) {
    for gate in &self.gates {
      open(gate, false);
    }
    for reader in self.readers.into_iter().flatten() {
      // A reader that has finished no longer listens.
      let _ignored = reader.finish.send(Ending::Finish);
      drop(reader.finish);
      if let Some(thread) = finished(reader.thread) {
        thread.join().unwrap();
      }
    }
    for comparison in self.comparisons.into_iter().flatten() {
      if let Some(thread) = comparison.thread.and_then(finished) {
        let _compared = thread.join().unwrap();
      }
    }
  }
}

/// Returns `thread` once it has finished, or `None` when it has not within
/// the catch-up time.
fn finished<T>(thread: JoinHandle<T>) -> Option<JoinHandle<T>> {
  let deadline = Instant::now() + dilated(Duration::from_secs(2));
  while !thread.is_finished() {
    if Instant::now() >= deadline {
      return None;
    }
    thread::yield_now();
  }
  Some(thread)
}

fn open(gate: &(Mutex<Option<bool>>, Condvar), panics: bool) {
  let (open, opened) = gate;
  let mut open = open.lock().unwrap();
  if open.is_none() {
    *open = Some(panics);
  }
  opened.notify_all();
}

fn replay(rows: &[Row]) -> Result<(), Box<Diverged>> {
  let mut replay = Replay::new(rows[0].empty);
  let mut outcome = Ok(());
  for row in rows {
    replay.apply(&row.action);
    outcome = replay.check(row);
    if outcome.is_err() {
      break;
    }
  }
  replay.finish_all();
  outcome
}

/// Reads the fixture: an object of runs, each a list of flat rows whose
/// values are the action's name, integers and lists of integers.
fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let mut runs = Vec::new();
  let json = json.trim().strip_prefix('{').and_then(|json| json.strip_suffix('}')).expect("an object of runs");
  for run in json.trim().strip_suffix(']').expect("a list of rows").split("],\n") {
    let (name, rows) = run.trim().split_once(":[").expect("a run");
    let rows = rows.strip_prefix('{').and_then(|rows| rows.strip_suffix('}')).expect("rows");
    runs.push((name.trim_matches('"').to_string(), rows.split("},{").map(row).collect()));
  }
  runs
}

fn row(text: &str) -> Row {
  let field = |name: &str| -> &str {
    let start = text.find(&format!("\"{name}\":")).expect("the field") + name.len() + 3;
    let rest = &text[start..];
    let end = if rest.starts_with('[') { rest.find(']').unwrap() + 1 } else { rest.find(',').unwrap_or(rest.len()) };
    &rest[..end]
  };
  let numbers = |name: &str| -> Vec<i64> {
    field(name).trim_matches(|c| c == '[' || c == ']').split(',').map(|n| n.parse().expect("an integer")).collect()
  };
  Row {
    action: field("action").trim_matches('"').to_string(),
    empty: field("empty") == "1",
    holder: numbers("holder"),
    phase: numbers("phase"),
    held: numbers("held"),
  }
}

#[test]
fn event_message_lending_replays_the_selected_runs() {
  let runs = runs(include_str!("../../../../tests/event_message_lending_traces.json"));
  assert_eq!(runs.len(), 10, "every run of the fixture is replayed");
  for (run, rows) in runs {
    if let Err(diverged) = replay(&rows) {
      panic!("{run}: {diverged:?}");
    }
  }
}

/// Replays the only run of a broken model's fixture, which must part from
/// the real envelopes at `step`, and hands both sides of that step to
/// `parted`.
fn rejects(json: &str, run: &str, step: &str, parted: impl Fn(&Observed, &Observed) -> bool) {
  let runs = runs(json);
  assert_eq!(runs.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), [run], "the broken run is replayed");
  for (run, rows) in runs {
    match replay(&rows).map_err(|diverged| *diverged) {
      | Err(Diverged { step: at, model, real }) if at == step && parted(&model, &real) => {},
      | Ok(()) => panic!("{run}: the envelopes follow the broken model"),
      | Err(diverged) => panic!("{run}: the replay must part at {step}: {diverged:?}"),
    }
  }
}

// Before #2476 a reader that found the message lent out read nothing. The
// real second reader waits instead.
#[test]
fn event_message_lending_rejects_a_reader_that_reads_nothing_while_lent() {
  rejects(
    include_str!("../../../../tests/event_message_lending_reads_nothing_while_lent_traces.json"),
    "secondReaderStartsTest",
    "start(2)",
    |model, real| model.phase == [READING, READ_NONE] && real.phase == [READING, WAITING],
  );
}

// A comparison that lends its own envelope first takes envelope 1 while it
// waits for envelope 0. The real `1 == 0` waits for envelope 0 first and
// leaves envelope 1 alone.
#[test]
fn event_message_lending_rejects_a_comparison_that_lends_its_own_envelope_first() {
  rejects(
    include_str!("../../../../tests/event_message_lending_lends_self_first_traces.json"),
    "crossedComparisonsTest",
    "lendNext(4)",
    |model, real| model.holder == [1, 1] && real.holder == [1, 0],
  );
}

// A reader whose closure panics and keeps the message out of the envelope.
// The real lent message goes back as the panic unwinds.
#[test]
fn event_message_lending_rejects_a_reader_that_keeps_the_message_on_panic() {
  rejects(
    include_str!("../../../../tests/event_message_lending_keeps_the_message_on_panic_traces.json"),
    "readerPanicsAloneTest",
    "abort(1)",
    |model, real| model.holder == [1, 0] && real.holder == [0, 0] && real.phase == [ABORTED, IDLE],
  );
}

// A reader that asks for another type and waits for the lent message. The
// real reader reads nothing at once.
#[test]
fn event_message_lending_rejects_a_reader_that_waits_for_another_type() {
  rejects(
    include_str!("../../../../tests/event_message_lending_waits_for_another_type_traces.json"),
    "otherTypeWhileLentTest",
    "startOther(2)",
    |model, real| model.phase == [READING, WAITING] && real.phase == [READING, OTHER_TYPE],
  );
}

// A comparison whose `PartialEq` panics and puts only one envelope back. The
// real comparison puts both back as the panic unwinds.
#[test]
fn event_message_lending_rejects_a_comparison_that_returns_one_envelope_on_panic() {
  rejects(
    include_str!("../../../../tests/event_message_lending_returns_one_on_compare_panic_traces.json"),
    "comparisonPanicsAloneTest",
    "compareAbort(3)",
    |model, real| model.holder == [1, 0] && real.holder == [0, 0],
  );
}
