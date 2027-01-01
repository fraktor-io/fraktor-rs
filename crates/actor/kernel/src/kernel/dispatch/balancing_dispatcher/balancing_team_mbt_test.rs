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

//! Model-based tests that replay `specs/balancing_team.qnt` traces against a
//! real [`BalancingTeam`] of real mailboxes via `quint-connect` (#70).
//!
//! A send is `Mailbox::send`, a member starts with `Mailbox::attach`, and a run
//! is the real `MailboxRun::run` on a thread of its own. Its handler tells the
//! driver which message it took and waits until the driver ends it, so a member
//! stays busy while the others go on. The run that a call hands over is taken
//! from the real `ManualExecutor`. The executor behind the pool only answers
//! whether it is full, as the executor of the trace does: from the number of
//! runs that hold a thread, and for a thread pool from the threads it has.
//!
//! After each step the driver compares the queue, the message each member
//! handles, what is done, the runs that wait, the status of each mailbox, its
//! system messages, and the members of the team with the model.
//!
//! The interleavings inside one call are for the model alone, and the fence
//! between them is for `tools/kernel-loom-tests`.

use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet},
  format,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::{
  result,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  time::Duration,
};
use std::{
  io,
  sync::mpsc::{channel, Receiver, Sender},
  thread,
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_port::{DispatcherExecutor, ExecutionFailure, Runnable};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestConfig, RunConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;

use super::BalancingTeam;
use crate::kernel::tests::NoSystem;
use crate::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::{next_actor_ref, ActorRef},
  },
  dispatch::{
    calling_thread::{ManualExecutor, ManualTask},
    mailbox::{Mailbox, MailboxCell, MailboxRun, Next, RunOutcome},
    message_queue::UnboundedQueue,
    pool::DispatcherPool,
    RunLimits, SystemMessage, Throughput,
  },
  executor::FunctionBoundary,
  message::{Envelope, Message},
  sync::{Arc, SpinLockFactory},
  tests::{
    assert_all_rejected, dilated, finishes_within, pick_bool, pick_i64, pick_value, rejected_as_named_with_start,
  },
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/balancing_team_impl.qnt";
const SEED: &str = "0x70";
const SAMPLES: usize = 400;
// A negative control needs one walk that meets its broken rule, and each trace
// costs time on a small runner.
const MUTANT_SAMPLES: usize = 20;
const STEPS: usize = 30;
// A run that never answers fails the replay instead of hanging the job.
const DEADLINE: Duration = Duration::from_secs(300);
const MEMBERS: [i64; 3] = [1, 2, 3];
const THROUGHPUT: u32 = 2;
const THREADS: usize = 2;

/// The part of the model's state that the real team shows.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct TeamState {
  queue: Vec<i64>,
  done: BTreeSet<i64>,
  team: Vec<i64>,
  created: BTreeMap<i64, bool>,
  closed: BTreeMap<i64, bool>,
  suspended: BTreeMap<i64, usize>,
  scheduled: BTreeMap<i64, bool>,
  tickets: BTreeMap<i64, i64>,
  holds: BTreeMap<i64, i64>,
  system: BTreeMap<i64, Vec<String>>,
  threads: usize,
}

impl TeamState {
  /// The status of a closed mailbox holds nothing but that it is closed.
  fn of_open_members(mut self) -> Self {
    for (member, closed) in &self.closed {
      if *closed {
        self.suspended.insert(*member, 0);
        self.scheduled.insert(*member, false);
      }
    }
    self
  }

  fn runs_waiting(&self) -> i64 {
    self.tickets.values().sum()
  }
}

/// The state of the model, without what a closed mailbox no longer shows.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(from = "TeamState")]
struct ComparedState(TeamState);

impl From<TeamState> for ComparedState {
  fn from(state: TeamState) -> Self {
    Self(state.of_open_members())
  }
}

/// What the thread of a run tells the driver.
enum Event {
  Took(i64),
  Ended(Option<MailboxRun<Worker>>),
}

/// The actor of a member.
struct Worker {
  events: Sender<Event>,
  /// Ends the message it handles, and says whether the handler fails.
  finishes: Receiver<bool>,
  created: Arc<AtomicBool>,
}

impl MailboxCell for Worker {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), mailbox: &Mailbox<Self>, envelope: Envelope) -> Next {
    let number = *envelope.message().downcast_ref::<i64>().expect("a numbered message");
    // Both ends are gone once the driver has given the trace up.
    drop(self.events.send(Event::Took(number)));
    if self.finishes.recv().unwrap_or(false) {
      mailbox.suspend();
    }
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), mailbox: &Mailbox<Self>, message: SystemMessage) {
    match message {
      | SystemMessage::Create { .. } => self.created.store(true, Ordering::Relaxed),
      | SystemMessage::Suspend => {
        mailbox.suspend();
      },
      | SystemMessage::Resume { .. } => {
        mailbox.resume();
      },
      // The end of an actor: the close of its mailbox, and the wake of another
      // member (`SharedTables::queued_to_dead_letters`).
      | SystemMessage::Terminate => {
        drop(mailbox.close());
        if let Some(run) = mailbox.reserve_teammate() {
          run.hand_over();
        }
      },
      | other => panic!("no step sends {}", system_name(&other)),
    }
  }
}

fn system_name(message: &SystemMessage) -> &'static str {
  match message {
    | SystemMessage::Create { .. } => "create",
    | SystemMessage::Suspend => "suspend",
    | SystemMessage::Resume { .. } => "resume",
    | SystemMessage::Terminate => "stop",
    | _ => "another system message",
  }
}

/// The executor of the team. The driver runs what is handed over, so it only
/// says whether it is full.
struct CountedThreads {
  kind: ExecutorKind,
  active: Arc<AtomicUsize>,
  /// The threads that a thread pool has.
  threads: Arc<AtomicUsize>,
}

/// What the executor compares its active threads with.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ExecutorKind {
  /// It has no `LoadMetrics`.
  Silent,
  /// All its threads (`ForkJoinExecutorConfigurator.scala:72`).
  ForkJoin,
  /// The threads it has now (`AbstractDispatcher.scala:535`).
  ThreadPool,
}

impl ExecutorKind {
  fn named(name: &str) -> Result<Self> {
    match name {
      | "silent" => Ok(Self::Silent),
      | "forkJoin" => Ok(Self::ForkJoin),
      | "threadPool" => Ok(Self::ThreadPool),
      | other => Err(io::Error::other(format!("unexpected executor `{other}`")).into()),
    }
  }
}

impl DispatcherExecutor for CountedThreads {
  fn execute(&self, task: Runnable) -> result::Result<(), ExecutionFailure> {
    drop(task);
    Ok(())
  }

  fn is_at_full_throttle(&self) -> bool {
    let active = self.active.load(Ordering::SeqCst);
    match self.kind {
      | ExecutorKind::Silent => false,
      | ExecutorKind::ForkJoin => active >= THREADS,
      | ExecutorKind::ThreadPool => active >= self.threads.load(Ordering::SeqCst),
    }
  }

  fn shutdown(&self) {}
}

struct Member {
  mailbox: Arc<Mailbox<Worker>>,
  created: Arc<AtomicBool>,
  events: Receiver<Event>,
  answers: Sender<Event>,
  finishes: Sender<bool>,
  runs: Vec<MailboxRun<Worker>>,
  holds: i64,
}

/// What the replayed traces reached.
#[derive(Default)]
struct Reached {
  woke_another: AtomicUsize,
  woke_on_leave: AtomicUsize,
  too_busy: AtomicUsize,
  without_teamwork: AtomicUsize,
  no_thread: AtomicUsize,
  shrunk: AtomicUsize,
}

struct TeamDriver {
  reached: Arc<Reached>,
  teamwork: bool,
  kind: ExecutorKind,
  active: Arc<AtomicUsize>,
  threads: Arc<AtomicUsize>,
  executor: Arc<ManualExecutor<Worker>>,
  team: Arc<BalancingTeam<Worker>>,
  members: BTreeMap<i64, Member>,
  sender: ActorRef,
  sent: i64,
  queue: Vec<i64>,
  done: BTreeSet<i64>,
}

impl Default for TeamDriver {
  fn default() -> Self {
    Self::new(Arc::new(Reached::default()), true, ExecutorKind::ForkJoin)
  }
}

impl TeamDriver {
  fn new(reached: Arc<Reached>, teamwork: bool, kind: ExecutorKind) -> Self {
    let active = Arc::new(AtomicUsize::new(0));
    let threads = Arc::new(AtomicUsize::new(0));
    let counted = CountedThreads { kind, active: Arc::clone(&active), threads: Arc::clone(&threads) };
    let executor = Arc::new(ManualExecutor::new(70, None, &SpinLockFactory));
    let pool = DispatcherPool::with_dispatchers(
      Vec::new(),
      None,
      None,
      Box::new(|_| panic!("the executor refuses nothing")),
      &SpinLockFactory,
    );
    pool.add(Arc::new(counted));
    executor.install_pool(pool, Arc::new(NoSystem));
    let team =
      Arc::new(BalancingTeam::new(Arc::new(UnboundedQueue::new(&SpinLockFactory)), teamwork, &SpinLockFactory));
    let members = MEMBERS.iter().map(|&number| (number, Self::member(&team, &executor))).collect();
    let root = RootActorPath::new(Address::new("fraktor", "balancing-team-mbt"));
    let sender = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));
    Self {
      reached,
      teamwork,
      kind,
      active,
      threads,
      executor,
      team,
      members,
      sender,
      sent: 0,
      queue: Vec::new(),
      done: BTreeSet::new(),
    }
  }

  fn member(team: &Arc<BalancingTeam<Worker>>, executor: &Arc<ManualExecutor<Worker>>) -> Member {
    let (answers, events) = channel();
    let (finishes, finished) = channel();
    let created = Arc::new(AtomicBool::new(false));
    let mailbox = Mailbox::for_actor(
      Arc::clone(team.queue()),
      RunLimits::new(Throughput::new(THROUGHPUT)),
      Arc::downgrade(executor),
      Arc::new(|_: Envelope, _| panic!("the team refuses nothing")),
    )
    .with_team(Some(Arc::clone(team)))
    .with_pool_slot(Some(0));
    let worker = Worker { events: answers.clone(), finishes: finished, created: Arc::clone(&created) };
    mailbox.install_cell(worker);
    Member { mailbox: Arc::new(mailbox), created, events, answers, finishes, runs: Vec::new(), holds: 0 }
  }

  fn at(&mut self, member: i64) -> &mut Member {
    self.members.get_mut(&member).expect("a member of the model")
  }

  /// Takes the runs that the last call handed to the executor, and returns the
  /// members they are for.
  fn collect_runs(&mut self) -> Vec<i64> {
    let mut woken = Vec::new();
    for (number, member) in &mut self.members {
      for task in self.executor.take_runs_of(&member.mailbox) {
        let ManualTask::Run(run) = task.into_task() else { panic!("a task that is no run") };
        member.runs.push(run);
        woken.push(*number);
      }
    }
    woken.iter().for_each(|_| self.submitted());
    woken
  }

  /// A thread pool makes a thread for a run until it has all of them.
  fn submitted(&self) {
    if self.kind == ExecutorKind::ThreadPool && self.threads.load(Ordering::SeqCst) < THREADS {
      self.threads.fetch_add(1, Ordering::SeqCst);
    }
  }

  fn join(&mut self, member: i64) {
    let mailbox = Arc::clone(&self.at(member).mailbox);
    assert!(mailbox.system_enqueue(SystemMessage::Create { failure: None }).is_ok(), "the mailbox is open");
    Mailbox::attach(&mailbox);
    self.collect_runs();
  }

  fn send(&mut self, to: i64) {
    self.sent += 1;
    self.queue.push(self.sent);
    let envelope = Envelope::without_recipient(Message::new(self.sent), self.sender.clone());
    let mailbox = Arc::clone(&self.at(to).mailbox);
    assert!(Mailbox::send(&mailbox, envelope).is_ok(), "the team takes every message");
    let woken = self.collect_runs();
    if woken.iter().any(|member| *member != to) {
      self.reached.woke_another.fetch_add(1, Ordering::Relaxed);
    }
    if woken.is_empty() && !self.teamwork {
      self.reached.without_teamwork.fetch_add(1, Ordering::Relaxed);
    }
    let (active, threads) = (self.active.load(Ordering::SeqCst), self.threads.load(Ordering::SeqCst));
    if woken.is_empty() && active >= THREADS {
      self.reached.too_busy.fetch_add(1, Ordering::Relaxed);
    }
    if woken.is_empty() && self.kind == ExecutorKind::ThreadPool && self.teamwork && active == threads {
      let reached = if threads == 0 { &self.reached.no_thread } else { &self.reached.shrunk };
      reached.fetch_add(usize::from(threads < THREADS), Ordering::Relaxed);
    }
  }

  fn post(&mut self, member: i64, message: SystemMessage) {
    let mailbox = Arc::clone(&self.at(member).mailbox);
    assert!(Mailbox::system_send(&mailbox, message).is_ok(), "the mailbox is open");
    self.collect_runs();
  }

  fn run(&mut self, member: i64) -> Result {
    let run = self.at(member).runs.pop().ok_or_else(|| io::Error::other(format!("no run waits for {member}")))?;
    let answers = self.at(member).answers.clone();
    self.active.fetch_add(1, Ordering::SeqCst);
    thread::spawn(move || {
      let again = match run.run(&mut (), None).outcome {
        | RunOutcome::Again(run) => Some(run),
        | RunOutcome::Idle => None,
      };
      drop(answers.send(Event::Ended(again)));
    });
    self.wait(member)
  }

  fn finish(&mut self, member: i64, fails: bool) -> Result {
    let handled = self.at(member).holds;
    self.at(member).holds = 0;
    self.done.insert(handled);
    self.at(member).finishes.send(fails)?;
    self.wait(member)
  }

  /// Waits until the run of `member` handles a message or has ended.
  fn wait(&mut self, member: i64) -> Result {
    match self.at(member).events.recv_timeout(dilated(DEADLINE))? {
      | Event::Took(number) => {
        if self.queue.first() != Some(&number) {
          return Err(io::Error::other(format!("{member} took {number} from the queue {:?}", self.queue)).into());
        }
        self.queue.remove(0);
        self.at(member).holds = number;
      },
      | Event::Ended(again) => {
        self.active.fetch_sub(1, Ordering::SeqCst);
        if again.is_some() {
          self.submitted();
        }
        self.at(member).runs.extend(again);
      },
    }
    let woken = self.collect_runs();
    if self.at(member).mailbox.is_closed() && !woken.is_empty() {
      self.reached.woke_on_leave.fetch_add(1, Ordering::Relaxed);
    }
    Ok(())
  }

  fn by_member<T>(&self, of: impl Fn(&Member) -> T) -> BTreeMap<i64, T> {
    self.members.iter().map(|(number, member)| (*number, of(member))).collect()
  }

  fn joined(&self) -> Vec<i64> {
    let joined = self.team.members.with(|members| Arc::clone(members));
    let number_of = |mailbox: *const Mailbox<Worker>| {
      self.members.iter().find(|(_, member)| Arc::as_ptr(&member.mailbox) == mailbox).map(|(number, _)| *number)
    };
    joined.iter().map(|member| number_of(member.as_ptr()).expect("a member of the model")).collect()
  }
}

impl State<TeamDriver> for ComparedState {
  fn from_driver(driver: &TeamDriver) -> Result<Self> {
    if driver.team.queue().number_of_messages() != driver.queue.len() {
      return Err(io::Error::other("the real queue holds another number of messages").into());
    }
    let state = TeamState {
      queue: driver.queue.clone(),
      done: driver.done.clone(),
      team: driver.joined(),
      created: driver.by_member(|member| member.created.load(Ordering::Relaxed)),
      closed: driver.by_member(|member| member.mailbox.is_closed()),
      suspended: driver.by_member(|member| member.mailbox.suspend_count()),
      scheduled: driver.by_member(|member| member.mailbox.status_for_replay().is_scheduled()),
      tickets: driver.by_member(|member| i64::try_from(member.runs.len()).expect("a small count")),
      holds: driver.by_member(|member| member.holds),
      system: driver.by_member(|member| {
        member.mailbox.queued_system_messages().iter().map(|message| system_name(message).to_string()).collect()
      }),
      threads: driver.threads.load(Ordering::SeqCst),
    };
    Ok(state.into())
  }
}

impl ReplayDriver for TeamDriver {
  type State = ComparedState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], ..Config::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let member = || pick_i64(step, "m");
    match step.action_taken() {
      | start if starts_trace(step) => {
        let (teamwork, kind) =
          (pick_bool(step, "teamwork")?, ExecutorKind::named(&pick_value::<String>(step, "executor")?)?);
        *self = Self::new(Arc::clone(&self.reached), teamwork, kind);
        if start != "emptyInit" {
          for number in MEMBERS {
            self.join(number);
            self.run(number)?;
          }
        }
      },
      | "replayJoin" => self.join(member()?),
      | "replaySend" => self.send(member()?),
      | "replayRun" => self.run(member()?)?,
      | "replayFinish" => self.finish(member()?, pick_bool(step, "fails")?)?,
      | "suspends" => self.post(member()?, SystemMessage::Suspend),
      | "resumes" => self.post(member()?, SystemMessage::Resume { cause: None }),
      | "shrinks" => {
        self.threads.fetch_sub(1, Ordering::SeqCst);
      },
      | "stops" => self.post(member()?, SystemMessage::Terminate),
      | "rests" => {},
      | other => return Err(io::Error::other(format!("unexpected balancing team action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for TeamDriver {
  type State = ComparedState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn starts_trace(step: &dyn StepView) -> bool {
  step.action_taken() == "emptyInit" || step.action_taken().starts_with("ready")
}

/// Replays the walks of `replayStep` that start with the action `init`.
fn config(init: &str, seed: &str, samples: usize) -> TestConfig<RunConfig> {
  TestConfig {
    test_name: format!("balancing_team {init}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: Some(init.to_string()),
      step: Some("replayStep".to_string()),
      max_samples: Some(samples),
      max_steps: Some(STEPS),
      seed: seed.to_string(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn balancing_team_replays() {
  finishes_within(dilated(DEADLINE), "the replay of balancing_team", || {
    let driver = TeamDriver::default();
    let reached = Arc::clone(&driver.reached);
    {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(config("emptyInit", SEED, SAMPLES)), driver)
      } else {
        run_test(driver, config("emptyInit", SEED, SAMPLES))
      }
    }
    .unwrap_or_else(|error| panic!("emptyInit: {error:#}"));
    let driver = TeamDriver { reached: Arc::clone(&reached), ..TeamDriver::default() };
    {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(config("readyInit", SEED, SAMPLES)), driver)
      } else {
        run_test(driver, config("readyInit", SEED, SAMPLES))
      }
    }
    .unwrap_or_else(|error| panic!("readyInit: {error:#}"));

    for (count, what) in [
      (&reached.woke_another, "woke an idle member for a busy one"),
      (&reached.woke_on_leave, "woke a member when another one left"),
      (&reached.too_busy, "met an executor without an idle thread"),
      (&reached.without_teamwork, "sent to a busy member without teamwork"),
      (&reached.no_thread, "met a thread pool without a thread"),
      (&reached.shrunk, "met a shrunk thread pool whose threads are busy"),
    ] {
      assert!(count.load(Ordering::Relaxed) > 0, "the traces never {what}");
    }
  });
}

type Differs = fn(&ComparedState, &ComparedState) -> bool;

/// The real team hands over one run that the broken model does not.
fn wakes_one_more(ComparedState(model): &ComparedState, ComparedState(real): &ComparedState) -> bool {
  real.runs_waiting() == model.runs_waiting() + 1 && real.queue == model.queue
}

/// The broken model hands over another run of a member that is scheduled already.
fn schedules_twice(ComparedState(model): &ComparedState, ComparedState(real): &ComparedState) -> bool {
  MEMBERS.iter().any(|member| real.scheduled[member] && model.tickets[member] > real.tickets[member])
}

// Negative controls: each start breaks one rule of the model, and the real team
// must differ from it on what that rule decides. Fewer than 1 in 30 random
// walks meet the rules that have a seed of their own, which is one that meets
// the rule within `MUTANT_SAMPLES`. A control that no walk meets fails the test.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn balancing_team_rejects_each_mutant() {
  let mutants: Vec<(&str, &str, Option<&str>, Differs)> = vec![
    ("readyNoWalk", SEED, Some("replaySend"), wakes_one_more),
    ("readySkipsSuspended", "0x11", Some("replaySend"), wakes_one_more),
    ("readySkipsClosed", "0x16", Some("replaySend"), wakes_one_more),
    ("readyNoWakeOnLeave", "0x4", None, wakes_one_more),
    ("readyNoLook", SEED, None, wakes_one_more),
    ("readyFirstOnly", SEED, None, wakes_one_more),
    ("readyAlwaysFull", SEED, None, wakes_one_more),
    // Here the model wakes one more: the real team asks the pool and stops.
    ("readyEmptyNotFull", "0x4", Some("replaySend"), |model, real| wakes_one_more(real, model)),
    ("readyIgnoresBit", SEED, None, schedules_twice),
    ("readyCloseDrains", SEED, None, |model, real| model.0.queue.is_empty() && !real.0.queue.is_empty()),
    ("readyTakesTwice", SEED, None, |model, real| model.0.queue.len() == real.0.queue.len() + 1),
    ("readyTakesSuspended", SEED, None, |model, real| {
      MEMBERS
        .iter()
        .any(|member| real.0.suspended[member] > 0 && model.0.holds[member] != 0 && real.0.holds[member] == 0)
    }),
  ];
  let cache_mode = ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache;
  finishes_within(dilated(DEADLINE), "the mutants of balancing_team", move || {
    assert_all_rejected(mutants.iter().map(|&(init, seed, at, differs)| {
      let cfg = config(init, seed, MUTANT_SAMPLES);
      let expected_traces = if cache_mode {
        Some(
          ItfRunner::verified_trace_count_for_config(env!("CARGO_MANIFEST_DIR"), &cfg)
            .unwrap_or_else(|err| panic!("{init}: failed to verify cached trace count: {err:#}")),
        )
      } else {
        Some(MUTANT_SAMPLES)
      };
      rejected_as_named_with_start(
        init,
        TeamDriver::default(),
        at,
        differs,
        starts_trace,
        expected_traces,
        |observed| {
          if cache_mode {
            ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &cfg, observed)
          } else {
            run_test(observed, cfg)
          }
        },
      )
    }));
  });
}
