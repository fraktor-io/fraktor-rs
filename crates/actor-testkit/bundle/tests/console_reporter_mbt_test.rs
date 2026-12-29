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

//! Replays `console_reporter_contract.qnt` on a real metrics kit.

// Replays named runs of `crates/actor-testkit/bundle/specs/interface/console_reporter_contract.qnt`
// from the fixed fixture `console_reporter_traces.json` (written by
// `python3 scripts/quint_run_fixtures.py console_reporter`, whose module
// `scripts/quint_fixtures/console_reporter.py` says which runs it selects and
// why) on a real `MetricsKit` and its scheduled report thread.
//
// The kit reports every 10 ms to a writer of the test. The writer passes each
// write and flush through a re-entrant lock (the model's `ReentrantLock`, the
// `StdoutLock`), which the callers A, B and D (each a thread of its own) take
// and release for `holdTheWriter` and `releaseTheWriter`. The writer also
// holds the reporter thread at the first write of each report, the only
// place a test can reach between the wake and the report:
// - a report the model takes (`wakeToReport`, or a report after a stop began
//   until the model's final report is released) gets a ticket and waits until
//   the replay reaches its `finishPrinting(ReporterThread)`;
// - any other report fails at once, before it prints, so a wake the model
//   does not take leaves nothing behind and the thread goes back to waiting.
// `wakeToReport` and `wakeToStop` wait, with a limit, until the thread has
// taken its ticket. `beginShutdown`, `beginDrop` and `beginReport` hand the
// call to the caller's thread; `construct` builds the kit. The other steps
// (taking the stop lock, setting the flag, joining) happen inside the kit.
//
// When the model's thread takes the output while a caller holds the writer,
// the ticket is released there, so the real thread waits on the writer's lock
// until the holder lets go, as the model's thread does.
//
// Before each step the test performs, before each step that lets the thread's
// report go on (`wakeToStop`, `finishPrinting(ReporterThread)`), and at the
// end of the run, the test waits, with a limit, until what it observes equals
// the model, and checks it again a moment later (20 ms while the model still
// runs a call): for each caller, whether its stop (or drop) is idle, running,
// or has returned; how many of the thread's reports have printed; and how many
// caller reports have printed. A call the model still runs is held by the
// writer or by the join, never by the clock. Each command waits until the
// caller's thread has begun it.
//
// One window is left open: between the start of a stop and the moment the
// stop sets the flag, a scheduled wake can take the ticket the model gives the
// final report. That report then stands for the final one, and the real final
// report finds the gate closed and ends the thread; the run still compares
// the same counts. The window is a few microseconds of a 10 ms interval. The
// mutant without a final report is rejected either way, because a ticket the
// model does not release keeps the stop from returning.
//
// The negative control replays runs of four mutants of the spec (a thread
// at a zero interval, a stop without the final report, a stop after the join
// that joins again, a concurrent stop that returns while another joins, as
// before #346), which the kit must reject in the calls.

use core::time::Duration;
use std::collections::BTreeMap;
use std::env;
use std::fmt::{self, Debug};
use std::io::{self, Write};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle, ThreadId};
use std::time::Instant;

use fraktor_testkit::metrics_kit::{ConsoleReporterSettings, MetricsKit, MetricsKitSettings, MetricsReporterKind};
use serde::Deserialize;

/// The interval of the scheduled reports.
use std::mem;
const INTERVAL: Duration = Duration::from_millis(10);
/// How long the kit may take to reach the model's state.
const SETTLE_LIMIT: Duration = Duration::from_secs(5);
/// How long the final check of a negative-control replay waits for an expected
/// divergence to hold before reporting it.
const MUTANT_END_SETTLE_LIMIT: Duration = Duration::from_millis(250);
/// How long a state that matched must keep matching.
const STEADY: Duration = Duration::from_millis(5);
/// How long a call the model still runs must keep running: a call that
/// returns at once has returned well before this.
const STEADY_IN_CALL: Duration = Duration::from_millis(20);
/// How long one replay, its teardown included, may take before the test
/// reports where it stopped.
const REPLAY_LIMIT: Duration = Duration::from_secs(60);
const CALLERS: [&str; 3] = ["A", "B", "D"];
/// The steps the test performs; the kit takes the others itself.
const INPUTS: [&str; 7] =
  ["construct", "wakeToReport", "beginReport", "holdTheWriter", "releaseTheWriter", "beginShutdown", "beginDrop"];

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|text| text.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

#[derive(Deserialize)]
struct Row {
  action: String,
  console: bool,
  #[serde(rename = "positiveInterval")]
  positive_interval: bool,
  writer: String,
  #[serde(rename = "writerLock")]
  writer_lock: String,
  thread: String,
  calls: BTreeMap<String, String>,
  printing: BTreeMap<String, String>,
  reports: u32,
  #[serde(rename = "callerReports")]
  caller_reports: u32,
}

impl Row {
  /// The step's action name and its thread (`T` for `ReporterThread`, `D`
  /// for `Drop`).
  fn step(&self) -> (&str, &str) {
    let (name, rest) = self.action.split_once('(').unwrap_or((self.action.as_str(), ""));
    let who = match rest.trim_end_matches(')').trim_matches('"') {
      | "ReporterThread" => "T",
      | "Drop" => "D",
      | other => other,
    };
    (name, who)
  }

  fn printing(&self, who: &str) -> bool {
    self.printing.get(who).is_some_and(|print| print != "NoPrint")
  }

  /// The model's state as the test observes it: a report is printed once it
  /// has left `printing`.
  fn expected(&self) -> Observed {
    let callers_printing = CALLERS.iter().filter(|caller| self.printing(caller)).count();
    Observed {
      calls: self.calls.clone(),
      thread_reports: self.reports - u32::from(self.printing("T")),
      caller_reports: self.caller_reports - u32::try_from(callers_printing).expect("three callers"),
    }
  }
}

type Runs = BTreeMap<String, Vec<Row>>;

fn runs(json: &str) -> Runs {
  serde_json::from_str(json).expect("decode the console reporter traces")
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  calls: BTreeMap<String, String>,
  thread_reports: u32,
  caller_reports: u32,
}

#[derive(Debug)]
enum Failure {
  /// The kit did not reach the model's state before `step`.
  Diverged { step: String, model: Observed, kit: Observed },
  /// The replay itself could not go on.
  Stuck(String),
}

impl fmt::Display for Failure {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Diverged { step, model, kit } => write!(f, "before {step}: the model is {model:?}, the kit is {kit:?}"),
      | Self::Stuck(reason) => write!(f, "the replay stopped: {reason}"),
    }
  }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug, Default)]
struct GateState {
  /// Reports of the thread the model takes (`wakeToReport`) and the thread
  /// has not begun yet.
  authorized: u32,
  /// Whether a report the replay did not authorize waits for a ticket: true
  /// from the first stop until the model's final report is released.
  accept: bool,
  /// Tickets handed to the thread's reports.
  arrived: u32,
  /// Tickets the replay let print.
  released: u32,
  /// Every ticket prints (the end of the run).
  open: bool,
  /// The thread's reports that printed to the end.
  printed: u32,
}

/// Where the reporter thread's reports wait for the replay.
#[derive(Default)]
struct Gate {
  state: Mutex<GateState>,
  changed: Condvar,
}

impl Gate {
  /// The thread begins a report: it waits for the replay with a ticket, or
  /// fails before it prints when the model takes no report now.
  fn arrive(&self) -> io::Result<()> {
    let mut state = lock(&self.state);
    if state.authorized > 0 {
      state.authorized -= 1;
    } else if !state.accept {
      return Err(io::Error::other("the model takes no report of the thread now"));
    }
    state.arrived += 1;
    let ticket = state.arrived;
    self.changed.notify_all();
    while state.released < ticket && !state.open {
      state = self.changed.wait(state).unwrap_or_else(PoisonError::into_inner);
    }
    Ok(())
  }

  fn update(&self, change: impl FnOnce(&mut GateState)) {
    change(&mut lock(&self.state));
    self.changed.notify_all();
  }

  fn printed(&self) -> u32 {
    lock(&self.state).printed
  }

  /// Waits until the thread has taken `count` tickets.
  fn await_tickets(&self, count: u32) -> Result<(), Failure> {
    let deadline = Instant::now() + dilated(SETTLE_LIMIT);
    let mut state = lock(&self.state);
    while state.arrived < count {
      let Some(left) = deadline.checked_duration_since(Instant::now()) else {
        return Err(Failure::Stuck(format!("the thread took {} of {count} tickets", state.arrived)));
      };
      state = self.changed.wait_timeout(state, left).unwrap_or_else(PoisonError::into_inner).0;
    }
    Ok(())
  }
}

/// The writer's own lock: re-entrant, like the `StdoutLock`.
#[derive(Default)]
struct WriterLock {
  owner: Mutex<Option<(ThreadId, u32)>>,
  freed: Condvar,
}

impl WriterLock {
  fn acquire(&self) {
    let me = thread::current().id();
    let mut owner = lock(&self.owner);
    loop {
      match *owner {
        | None => {
          *owner = Some((me, 1));
          return;
        },
        | Some((holder, depth)) if holder == me => {
          *owner = Some((me, depth + 1));
          return;
        },
        | Some(_) => owner = self.freed.wait(owner).unwrap_or_else(PoisonError::into_inner),
      }
    }
  }

  fn release(&self) {
    let mut owner = lock(&self.owner);
    *owner = match *owner {
      | Some((holder, depth)) if depth > 1 => Some((holder, depth - 1)),
      | _ => None,
    };
    self.freed.notify_all();
  }

  /// One write through the lock.
  fn pass(&self) {
    self.acquire();
    self.release();
  }
}

/// The kit's writer. Only the kit's report thread has no name: the test's
/// threads all have one.
struct Output {
  gate: Arc<Gate>,
  lock: Arc<WriterLock>,
  reporting: bool,
}

fn on_the_report_thread() -> bool {
  thread::current().name().is_none()
}

impl Write for Output {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    if on_the_report_thread() && !self.reporting {
      self.gate.arrive()?;
      self.reporting = true;
    }
    self.lock.pass();
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    self.lock.pass();
    if on_the_report_thread() && self.reporting {
      self.reporting = false;
      self.gate.update(|state| state.printed += 1);
    }
    Ok(())
  }
}

enum Command {
  Shutdown(Arc<MetricsKit>),
  DropKit(Arc<MetricsKit>),
  Report(Arc<MetricsKit>),
  Hold,
  Release,
}

/// What the callers' threads did, as the test observes it.
#[derive(Debug)]
struct Board {
  calls: BTreeMap<String, String>,
  caller_reports: u32,
  holding: BTreeMap<String, bool>,
  /// How many commands each caller's thread has begun.
  begun: BTreeMap<String, u32>,
  /// What each caller's thread is doing, for the report of a replay that
  /// does not end.
  doing: BTreeMap<String, &'static str>,
}

impl Default for Board {
  fn default() -> Self {
    let calls: BTreeMap<String, String> =
      CALLERS.iter().map(|caller| ((*caller).to_owned(), "Idle".to_owned())).collect();
    let holding: BTreeMap<String, bool> = CALLERS.iter().map(|caller| ((*caller).to_owned(), false)).collect();
    let doing: BTreeMap<String, &'static str> = CALLERS.iter().map(|caller| ((*caller).to_owned(), "idle")).collect();
    let begun: BTreeMap<String, u32> = CALLERS.iter().map(|caller| ((*caller).to_owned(), 0)).collect();
    Self { calls, caller_reports: 0, holding, begun, doing }
  }
}

/// What a replay shares with the test that waits for it.
#[derive(Default)]
struct Shared {
  gate: Arc<Gate>,
  board: Arc<Mutex<Board>>,
  at: Mutex<String>,
}

impl Shared {
  fn mark(&self, at: String) {
    *lock(&self.at) = at;
  }

  /// Where the replay is, without waiting for a lock a stuck thread holds.
  fn report(&self) -> String {
    fn peek<T: Debug>(mutex: &Mutex<T>) -> String {
      mutex.try_lock().map_or_else(|_| "(locked)".to_owned(), |value| format!("{:?}", *value))
    }
    format!("at {}; gate {}; callers {}", peek(&self.at), peek(&self.gate.state), peek(&*self.board))
  }
}

struct Caller {
  commands: Sender<Command>,
  thread: JoinHandle<()>,
}

fn spawn_caller(name: &'static str, board: Arc<Mutex<Board>>, writer_lock: Arc<WriterLock>) -> Caller {
  let (commands, received) = mpsc::channel();
  let thread = thread::Builder::new()
    .name(name.to_owned())
    .spawn(move || {
      let mut holds = 0;
      for command in received {
        let doing = match &command {
          | Command::Shutdown(_) => "shutdown_metrics",
          | Command::DropKit(_) => "drop",
          | Command::Report(_) => "report_metrics",
          | Command::Hold => "taking the writer",
          | Command::Release => "releasing the writer",
        };
        {
          let mut board = lock(&board);
          board.doing.insert(name.to_owned(), doing);
          *board.begun.entry(name.to_owned()).or_default() += 1;
        }
        match command {
          | Command::Shutdown(kit) => {
            kit.shutdown_metrics();
            drop(kit);
            lock(&board).calls.insert(name.to_owned(), "Returned".to_owned());
          },
          | Command::DropKit(kit) => {
            drop(Arc::into_inner(kit).expect("the drop owns the last handle of the kit"));
            lock(&board).calls.insert(name.to_owned(), "Returned".to_owned());
          },
          | Command::Report(kit) => {
            kit.report_metrics().expect("a report without gauges reads nothing that fails");
            drop(kit);
            lock(&board).caller_reports += 1;
          },
          | Command::Hold => {
            writer_lock.acquire();
            holds += 1;
            lock(&board).holding.insert(name.to_owned(), true);
          },
          | Command::Release => {
            writer_lock.release();
            holds -= 1;
            lock(&board).holding.insert(name.to_owned(), false);
          },
        }
        lock(&board).doing.insert(name.to_owned(), "idle");
      }
      for _ in 0..holds {
        writer_lock.release();
      }
    })
    .expect("spawn a caller thread");
  Caller { commands, thread }
}

struct Replay {
  shared: Arc<Shared>,
  board: Arc<Mutex<Board>>,
  gate: Arc<Gate>,
  writer_lock: Arc<WriterLock>,
  callers: BTreeMap<&'static str, Caller>,
  kit: Option<Arc<MetricsKit>>,
  stop_begun: bool,
  final_released: bool,
  /// The thread's report went on at `takeTheOutput`, to wait for a writer
  /// a caller holds, before the model's `finishPrinting`.
  released_early: bool,
  /// How many commands the test sent to each caller.
  sent: BTreeMap<String, u32>,
}

impl Replay {
  fn new(shared: Arc<Shared>) -> Self {
    let board = Arc::clone(&shared.board);
    let gate = Arc::clone(&shared.gate);
    let writer_lock = Arc::new(WriterLock::default());
    let callers = CALLERS
      .map(|name| (name, spawn_caller(name, Arc::clone(&board), Arc::clone(&writer_lock))))
      .into_iter()
      .collect();
    Self {
      shared,
      board,
      gate,
      writer_lock,
      callers,
      kit: None,
      stop_begun: false,
      final_released: false,
      released_early: false,
      sent: BTreeMap::new(),
    }
  }

  fn observe(&self) -> Observed {
    let board = lock(&self.board);
    Observed { calls: board.calls.clone(), thread_reports: self.gate.printed(), caller_reports: board.caller_reports }
  }

  /// Waits until the kit shows the model's state, and shows it again after
  /// `STEADY` (or `steady_in_call` while a call is still running).
  fn settle(&self, step: &str, model: &Observed, limit: Duration, steady_in_call: Duration) -> Result<(), Failure> {
    let deadline = Instant::now() + dilated(limit);
    let steady = dilated(if model.calls.values().any(|call| call == "InCall") { steady_in_call } else { STEADY });
    loop {
      if self.observe() == *model {
        thread::sleep(steady);
        if self.observe() == *model {
          return Ok(());
        }
      }
      if Instant::now() >= deadline {
        return Err(Failure::Diverged { step: step.to_owned(), model: model.clone(), kit: self.observe() });
      }
      thread::sleep(dilated(Duration::from_millis(1)));
    }
  }

  /// Hands `command` to the caller `who` and waits until its thread has
  /// begun it.
  fn send(&mut self, who: &str, command: Command) -> Result<(), Failure> {
    let caller = self.callers.get(who).ok_or_else(|| Failure::Stuck(format!("no caller {who}")))?;
    caller.commands.send(command).map_err(|_| Failure::Stuck(format!("the caller {who} has ended")))?;
    let sent = self.sent.entry(who.to_owned()).or_default();
    *sent += 1;
    let sent = *sent;
    let deadline = Instant::now() + dilated(SETTLE_LIMIT);
    while lock(&self.board).begun.get(who).copied().unwrap_or_default() < sent {
      if Instant::now() >= deadline {
        return Err(Failure::Stuck(format!("the caller {who} did not begin its command")));
      }
      thread::sleep(dilated(Duration::from_millis(1)));
    }
    Ok(())
  }

  /// Whether the test compares the states before `row`: before each step it
  /// performs, and before each step that lets the thread's report go on,
  /// where every call the model still runs waits for the thread.
  fn compares_before(&self, row: &Row) -> bool {
    match row.step() {
      | (name, _) if INPUTS.contains(&name) => true,
      | ("wakeToStop" | "finalReport", _) => true,
      | ("finishPrinting", "T") => !self.released_early,
      | _ => false,
    }
  }

  fn kit(&self) -> Result<Arc<MetricsKit>, Failure> {
    self.kit.as_ref().map(Arc::clone).ok_or_else(|| Failure::Stuck("no kit".to_owned()))
  }

  fn await_holding(&self, who: &str, holding: bool) -> Result<(), Failure> {
    let deadline = Instant::now() + dilated(SETTLE_LIMIT);
    while lock(&self.board).holding.get(who) != Some(&holding) {
      if Instant::now() >= deadline {
        return Err(Failure::Stuck(format!("the caller {who} did not change its hold of the writer")));
      }
      thread::sleep(dilated(Duration::from_millis(1)));
    }
    Ok(())
  }

  /// A stop or a drop begins: from now on the thread's reports wait for a
  /// ticket, until the model's final report is released.
  fn begin_stop(&mut self, who: &str) {
    self.stop_begun = true;
    let accept = !self.final_released;
    self.gate.update(|state| state.accept = accept);
    lock(&self.board).calls.insert(who.to_owned(), "InCall".to_owned());
  }

  fn construct(&mut self, row: &Row) -> Result<(), Failure> {
    if row.writer != "ReentrantLock" {
      return Err(Failure::Stuck(format!("no writer for {}", row.writer)));
    }
    let reporters = if row.console { vec![MetricsReporterKind::Console] } else { Vec::new() };
    let interval = if row.positive_interval { INTERVAL } else { Duration::ZERO };
    let settings = MetricsKitSettings {
      reporters,
      console: ConsoleReporterSettings { scheduled_report_interval: interval, verbose: false },
    };
    let output = Output { gate: Arc::clone(&self.gate), lock: Arc::clone(&self.writer_lock), reporting: false };
    self.kit = Some(Arc::new(MetricsKit::with_output(settings, Box::new(output))));
    Ok(())
  }

  fn step(&mut self, previous: &Row, row: &Row) -> Result<(), Failure> {
    match row.step() {
      // The model's thread takes the output while a caller holds the writer:
      // the real thread goes on, to wait for the writer's lock.
      | ("takeTheOutput", "T") if row.writer_lock != "Free" => {
        self.released_early = true;
        self.gate.update(|state| state.released += 1);
      },
      | ("initWith" | "takeTheOutput" | "setTheFlag" | "lookAtTheThread" | "joinReturn" | "waitReturn", _) => {},
      | ("construct", _) => self.construct(row)?,
      | ("wakeToReport", _) => {
        self.gate.update(|state| state.authorized += 1);
        self.gate.await_tickets(row.reports)?;
      },
      // A mutant whose final report is only the wake keeps the name.
      | ("wakeToStop" | "finalReport", _) => self.gate.await_tickets(row.reports)?,
      | ("finishPrinting", "T") => {
        if previous.thread == "FinalReporting" {
          self.final_released = true;
        }
        let accept = self.stop_begun && !self.final_released;
        let release = u32::from(!mem::take(&mut self.released_early));
        self.gate.update(|state| {
          state.released += release;
          state.accept = accept;
        });
      },
      | ("finishPrinting", _) => {},
      | ("beginShutdown", who) => {
        let kit = self.kit()?;
        self.begin_stop(who);
        self.send(who, Command::Shutdown(kit))?;
      },
      // `beginDrop` names no thread: the drop is D's.
      | ("beginDrop", _) => {
        let kit = self.kit.take().ok_or_else(|| Failure::Stuck("no kit to drop".to_owned()))?;
        self.begin_stop("D");
        self.send("D", Command::DropKit(kit))?;
      },
      | ("beginReport", who) => {
        let kit = self.kit()?;
        self.send(who, Command::Report(kit))?;
      },
      | ("holdTheWriter", who) => {
        self.send(who, Command::Hold)?;
        self.await_holding(who, true)?;
      },
      | ("releaseTheWriter", who) => {
        self.send(who, Command::Release)?;
        self.await_holding(who, false)?;
      },
      | (other, _) => return Err(Failure::Stuck(format!("unexpected step `{other}`"))),
    }
    Ok(())
  }
}

impl Drop for Replay {
  /// Lets every report print, ends the callers' threads once their calls
  /// return, then drops the kit, which stops its thread.
  fn drop(&mut self) {
    self.shared.mark("teardown: joining the callers".to_owned());
    self.gate.update(|state| state.open = true);
    // Every caller first lets go of the writer, so no join waits on a hold.
    let threads: Vec<JoinHandle<()>> = mem::take(&mut self.callers).into_values().map(|caller| caller.thread).collect();
    for thread in threads {
      drop(thread.join());
    }
    self.shared.mark("teardown: dropping the kit".to_owned());
    drop(self.kit.take());
  }
}

fn replay(
  rows: &[Row],
  shared: &Arc<Shared>,
  end_settle_limit: Duration,
  end_steady_in_call: Duration,
) -> Result<(), Failure> {
  let mut replay = Replay::new(Arc::clone(shared));
  let mut previous: Option<&Row> = None;
  for row in rows {
    if let Some(before) = previous {
      if replay.compares_before(row) {
        shared.mark(format!("before {}", row.action));
        replay.settle(&row.action, &before.expected(), SETTLE_LIMIT, STEADY_IN_CALL)?;
      }
    }
    shared.mark(format!("step {}", row.action));
    replay.step(previous.unwrap_or(row), row)?;
    previous = Some(row);
  }
  shared.mark("the end".to_owned());
  match previous {
    | Some(last) => replay.settle("the end", &last.expected(), end_settle_limit, end_steady_in_call),
    | None => Err(Failure::Stuck("an empty run".to_owned())),
  }
}

/// Replays `rows` on a thread of its own, and reports where the replay is if
/// it has not ended, teardown included, within `REPLAY_LIMIT`.
fn replay_within_limit(
  rows: Vec<Row>,
  end_settle_limit: Duration,
  end_steady_in_call: Duration,
) -> Result<(), Failure> {
  let shared = Arc::new(Shared::default());
  let (done, outcome) = mpsc::channel();
  let replaying = Arc::clone(&shared);
  thread::Builder::new()
    .name("console-reporter-replay".to_owned())
    .spawn(move || drop(done.send(replay(&rows, &replaying, end_settle_limit, end_steady_in_call))))
    .expect("spawn the replay");
  let limit = dilated(REPLAY_LIMIT);
  match outcome.recv_timeout(limit) {
    | Ok(result) => result,
    | Err(RecvTimeoutError::Timeout) => Err(Failure::Stuck(format!("no end within {limit:?}: {}", shared.report()))),
    | Err(RecvTimeoutError::Disconnected) => {
      Err(Failure::Stuck(format!("the replay thread ended without a result: {}", shared.report())))
    },
  }
}

#[test]
fn console_reporter_replays_the_selected_runs() {
  for (run, rows) in runs(include_str!("console_reporter_traces.json")) {
    if let Err(failure) = replay_within_limit(rows, SETTLE_LIMIT, STEADY_IN_CALL) {
      panic!("{run}: {failure}");
    }
  }
}

#[test]
fn console_reporter_rejects_each_mutant() {
  let mutants = [
    ("thread_at_zero_interval", include_str!("console_reporter_thread_at_zero_interval_traces.json")),
    ("no_final_report", include_str!("console_reporter_no_final_report_traces.json")),
    ("second_stop_joins", include_str!("console_reporter_second_stop_joins_traces.json")),
    ("concurrent_stop_returns_early", include_str!("console_reporter_concurrent_stop_returns_early_traces.json")),
  ];
  for (mutant, json) in mutants {
    for (run, rows) in runs(json) {
      match replay_within_limit(rows, MUTANT_END_SETTLE_LIMIT, MUTANT_END_SETTLE_LIMIT) {
        // Each mutant changes where its run ends, not a state before.
        | Err(Failure::Diverged { step, model, kit }) if step == "the end" && model.calls != kit.calls => {},
        | Ok(()) => panic!("{mutant} {run}: the kit follows the mutant"),
        | Err(failure) => panic!("{mutant} {run}: the kit must differ from the mutant in the calls: {failure}"),
      }
    }
  }
}
