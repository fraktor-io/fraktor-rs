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

//! Replays `specs/impl/dispatcher_direct_run_impl.qnt`,
//! `specs/impl/dispatcher_direct_run_refusal_impl.qnt`, and
//! `specs/impl/dispatcher_direct_run_turn_impl.qnt` on a real [`Executor`]
//! whose pool hands every mailbox to the replay (#105, #1564, #2446, #2480).
//!
//! Each context of the model is a thread. It makes one call at a time and
//! stops where the system calls out: in `execute` of the executor and in
//! `receive` of an actor. The dispatcher of the system is a real one, which
//! shuts its executor down and makes another when the replay asks for it.

use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet, VecDeque},
  format,
  rc::Rc,
  string::{String, ToString},
  vec::Vec,
};
use core::{
  cell::{Cell, RefCell},
  result,
  time::Duration,
};

use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use portable_atomic::{AtomicBool, Ordering};
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;

use super::pooled_ticket_test::executor_on;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::mailbox::{Mailbox, MailboxRun};
use crate::kernel::dispatch::pool::ExecutorLink;
use crate::kernel::dispatch::Throughput;
use crate::kernel::executor::actor_cell::ActorCell;
use crate::kernel::executor::executor_value::Executor;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::tests::{
  assert_all_rejected, dilated, pick_i64, pick_value, rejected_as_named, resolve_seed, ChannelBoundary, StdLockFactory,
};

use std::io;
use std::panic::resume_unwind;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Mutex;
use std::thread::{self, JoinHandle};
use std::thread_local;

const SPEC: &str = "../../crates/actor/kernel/specs/impl/dispatcher_direct_run_impl.qnt";
const MAIN: &str = "dispatcher_direct_run_replay";
const REFUSAL_SPEC: &str = "../../crates/actor/kernel/specs/impl/dispatcher_direct_run_refusal_impl.qnt";
const REFUSAL_MAIN: &str = "dispatcher_direct_run_refusal_replay";
const TURN_SPEC: &str = "../../crates/actor/kernel/specs/impl/dispatcher_direct_run_turn_impl.qnt";
const TURN_MAIN: &str = "dispatcher_direct_run_turn_replay";
const SEED: &str = "0x105";
const CONTEXTS: [i64; 5] = [1, 2, 3, 11, 12];
const MAILBOXES: [&str; 2] = ["a", "b"];
const PATIENCE: Duration = Duration::from_secs(20);

type Task = Runnable;
type Named = (String, i64);

#[derive(Clone, Debug, PartialEq, Eq)]
enum Place {
  Idle,
  Reserved(String),
  /// `old`: the executor has been replaced since the mailbox learned it.
  InExecute {
    named: Option<Named>,
    again: bool,
    old: bool,
  },
  InReceive(String),
  /// In `execute` after a run, with the ticket of a slot and not with a mailbox.
  /// `has_link`: the thread has a reference to its link beside the mailbox's.
  FollowsUp {
    has_link: bool,
  },
}

#[derive(Debug, PartialEq, Eq)]
struct SeenMailbox {
  closed: bool,
  scheduled: Option<bool>,
  waiting: i64,
  messages: i64,
  /// Whether the link to its executor is in the mailbox. A thread that runs the
  /// mailbox has it out (#2480).
  linked: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct Seen {
  mailboxes: BTreeMap<String, SeenMailbox>,
  boxes: BTreeSet<Named>,
  shares: i64,
  open: bool,
  places: BTreeMap<i64, Place>,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "Model")]
struct Observed(Seen);

#[derive(Deserialize)]
struct Model {
  s: ModelState,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  sched: BTreeMap<String, bool>,
  closed: BTreeMap<String, bool>,
  waiting: BTreeMap<String, i64>,
  msgs: BTreeMap<String, i64>,
  link: BTreeMap<String, String>,
  boxes: BTreeSet<Named>,
  shares: i64,
  open: bool,
  pc: BTreeMap<i64, String>,
  at: BTreeMap<i64, String>,
  no: BTreeMap<i64, i64>,
  asked: BTreeMap<i64, String>,
}

impl ModelState {
  fn place(&self, c: i64) -> Place {
    let in_execute = |again| Place::InExecute {
      named: Some((self.at[&c].clone(), self.no[&c])),
      again,
      old: self.open && self.asked[&c] == "old",
    };
    match self.pc[&c].as_str() {
      | "idle" => Place::Idle,
      | "won" => Place::Reserved(self.at[&c].clone()),
      | "hand" => in_execute(false),
      | "refused" if !self.open => Place::Idle,
      | "refused" => in_execute(true),
      | "running" => Place::InReceive(self.at[&c].clone()),
      | "follow" => Place::FollowsUp { has_link: self.asked[&c] != "none" },
      | other => panic!("a step of the replay ends at `{other}`"),
    }
  }
}

impl From<Model> for Observed {
  fn from(Model { s }: Model) -> Self {
    let seen = |m: &str| SeenMailbox {
      closed: s.closed[m],
      scheduled: (!s.closed[m]).then(|| s.sched[m]),
      waiting: s.waiting[m],
      messages: s.msgs[m],
      linked: s.link[m] != "none",
    };
    Self(Seen {
      mailboxes: MAILBOXES.iter().map(|&m| (m.to_string(), seen(m))).collect(),
      boxes: s.boxes.clone(),
      shares: s.shares,
      open: s.open,
      places: CONTEXTS.iter().map(|&c| (c, s.place(c))).collect(),
    })
  }
}

fn count(n: usize) -> i64 {
  i64::try_from(n).expect("a small count")
}

enum Stop {
  /// `task` is the address that the task has, which tells a mailbox from a ticket.
  Execute {
    task: usize,
    again: bool,
    is_shut: Arc<AtomicBool>,
  },
  Receive(usize),
  CallEnds,
}

enum Answer {
  Take,
  Refuse,
  Return(Option<Task>),
}

struct Seat {
  stops: Sender<Stop>,
  answers: Receiver<Answer>,
  refused: Cell<usize>,
}

impl Seat {
  fn stop(&self, at: Stop) -> Option<Answer> {
    self.stops.send(at).ok()?;
    self.answers.recv().ok()
  }
}

thread_local! {
  static SEAT: RefCell<Option<Seat>> = const { RefCell::new(None) };
}

/// One executor of the dispatcher. All of them leave what they take in one queue.
#[derive(Default)]
struct AskingExecutor {
  tasks: Arc<Mutex<VecDeque<Task>>>,
  is_shut: Arc<AtomicBool>,
}

impl AskingExecutor {
  fn taken(&self) -> Option<Task> {
    self.tasks.lock().unwrap().pop_front()
  }

  /// Makes another executor for the same queue.
  fn another(&self) -> Self {
    Self { tasks: Arc::clone(&self.tasks), is_shut: Arc::default() }
  }
}

impl DispatcherExecutor for AskingExecutor {
  fn execute(&self, task: Task) -> result::Result<(), ExecutionFailure> {
    let ticket = task.data() as usize;
    let answer = SEAT.with_borrow(|seat| {
      let Some(seat) = seat else { return Some(Answer::Take) };
      let again = seat.refused.take() == ticket;
      let answer = seat.stop(Stop::Execute { task: ticket, again, is_shut: Arc::clone(&self.is_shut) });
      if matches!(answer, Some(Answer::Refuse)) && !again {
        seat.refused.set(ticket);
      }
      answer
    });
    match answer {
      | Some(Answer::Refuse) => return Err(RejectedExecution::new(task).into()),
      | Some(Answer::Take) => self.tasks.lock().unwrap().push_back(task),
      | _ => drop(task),
    }
    Ok(())
  }

  fn shutdown(&self) {
    self.is_shut.store(true, Ordering::SeqCst);
  }
}

impl DispatcherExecutorFactory for AskingExecutor {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.another())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.another())
  }
}

struct AskingActor(usize);

impl Actor for AskingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    let answer = SEAT.with_borrow(|seat| seat.as_ref()?.stop(Stop::Receive(self.0)));
    if let Some(Answer::Return(Some(call))) = answer {
      call.run();
    }
    Ok(())
  }
}

struct Context {
  calls: Option<Sender<Task>>,
  answers: Option<Sender<Answer>>,
  stops: Receiver<Stop>,
  thread: Option<JoinHandle<()>>,
  place: Place,
  hands: Option<usize>,
  /// The mailbox that the context runs, and the link that this had before.
  ran: Option<(usize, Weak<ExecutorLink<ActorCell>>)>,
  /// Whether the executor that the context asked last has been shut down.
  is_shut: Arc<AtomicBool>,
}

impl Context {
  fn new() -> Self {
    let (calls, inbox) = channel::<Task>();
    let (answers, answered) = channel();
    let (stopped, stops) = channel();
    let thread = thread::spawn(move || {
      SEAT.set(Some(Seat { stops: stopped.clone(), answers: answered, refused: Cell::new(0) }));
      for call in inbox {
        call.run();
        stopped.send(Stop::CallEnds).expect("the replay waits for the end of a call");
      }
    });
    Self {
      calls: Some(calls),
      answers: Some(answers),
      stops,
      thread: Some(thread),
      place: Place::Idle,
      hands: None,
      ran: None,
      is_shut: Arc::default(),
    }
  }

  fn answer(&self, answer: Answer) -> Result {
    self.answers.as_ref().expect("the replay is not over").send(answer).map_err(|_| missing("thread to answer").into())
  }
}

impl Drop for Context {
  fn drop(&mut self) {
    drop(self.calls.take());
    drop(self.answers.take());
    let ended = self.thread.take().expect("one drop").join();
    if let (Err(failure), false) = (ended, thread::panicking()) {
      resume_unwind(failure);
    }
  }
}

struct System {
  executor: Arc<Executor>,
  mailboxes: Vec<(Arc<Mailbox<ActorCell>>, Cell<i64>)>,
  tickets: AskingExecutor,
  sender: ActorRef,
}

impl System {
  fn new() -> Self {
    let tickets = AskingExecutor::default();
    let boundary = Arc::new(ChannelBoundary::new());
    let executor =
      executor_on("DirectRun", &boundary, Arc::new(tickets.another()), Throughput::new(1), Arc::new(StdLockFactory));
    let actors: Vec<ActorRef> = (0..MAILBOXES.len())
      .map(|index| executor.try_spawn_user(Props::new(move || AskingActor(index)), None).unwrap())
      .collect();
    while let Some(ticket) = tickets.taken() {
      ticket.run();
    }
    executor.run_until_idle();
    let mailboxes = actors
      .iter()
      .map(|actor| {
        let mailbox = executor.mailbox_of(actor).expect("the actor lives");
        (mailbox, Cell::new(0))
      })
      .collect();
    Self { executor, mailboxes, tickets, sender: actors[0].no_sender() }
  }

  fn message(&self) -> Envelope {
    Envelope::without_recipient(Message::new("message"), self.sender.clone())
  }

  /// Counts one more run that was left in the mailbox and returns its number.
  /// The kernel gives a run no number. The model does, to tell the runs apart.
  fn left(&self, index: usize) -> Option<i64> {
    let (mailbox, last) = &self.mailboxes[index];
    last.set(last.get() + 1);
    mailbox.has_waiting_run().then(|| last.get())
  }

  fn waiting(&self, index: usize) -> Option<i64> {
    let (mailbox, last) = &self.mailboxes[index];
    mailbox.has_waiting_run().then(|| last.get())
  }

  /// The address that the task of the executor has for `mailbox`.
  fn address(&self, mailbox: &str) -> *const () {
    let index = MAILBOXES.iter().position(|name| *name == mailbox).expect("one of the two");
    Arc::as_ptr(&self.mailboxes[index].0).cast()
  }

  /// Whether somebody beside the mailbox `index` has a reference to `link`.
  fn is_kept_by_a_thread(&self, index: usize, link: &Weak<ExecutorLink<ActorCell>>) -> bool {
    let in_mailbox = self.mailboxes[index].0.link().is_some_and(|own| Weak::ptr_eq(&Arc::downgrade(&own), link));
    Weak::strong_count(link) > usize::from(in_mailbox)
  }

  /// Lets the dispatcher shut its executor down, as it does once nobody has
  /// used it for its `shutdown-timeout`, so that the next caller makes another.
  /// The actors stay, which `Dispatcher.shutdown` does not ask about.
  fn replace_executor(&self) -> Result {
    let slot = self.mailboxes[0].0.pool_slot().ok_or_else(|| missing("slot of a pool"))?;
    let pool = self.executor.manual.pool().ok_or_else(|| missing("pool"))?;
    let dispatcher = pool.dispatcher(slot).ok_or_else(|| missing("dispatcher"))?;
    let inhabitants = dispatcher.inhabitants();
    (0..inhabitants).for_each(|_| dispatcher.detach());
    dispatcher.shutdown_timer_fired();
    (0..inhabitants).for_each(|_| dispatcher.attach());
    Ok(())
  }

  fn closes(&self, index: usize) -> Task {
    let (executor, mailbox) = (Arc::clone(&self.executor), Arc::clone(&self.mailboxes[index].0));
    Runnable::new(move || {
      drop(mailbox.close());
      drop(executor.manual.take_runs_of(&mailbox));
    })
  }

  fn see_mailbox(&self, index: usize, receiving: usize) -> SeenMailbox {
    let mailbox = &self.mailboxes[index].0;
    let status = mailbox.status_for_replay();
    SeenMailbox {
      closed: status.is_closed(),
      scheduled: (!status.is_closed()).then(|| status.is_scheduled()),
      waiting: self.waiting(index).unwrap_or(0),
      messages: count(mailbox.number_of_messages() + receiving),
      linked: mailbox.link().is_some(),
    }
  }
}

struct Replay {
  contexts: BTreeMap<i64, Context>,
  reserved: BTreeMap<i64, (usize, MailboxRun<ActorCell>)>,
  boxes: BTreeMap<Named, Task>,
  system: System,
  /// Whether the executor has died, after which it takes nothing.
  is_dead: bool,
  steps: Rc<RefCell<BTreeSet<String>>>,
}

impl Default for Replay {
  fn default() -> Self {
    Self {
      contexts: CONTEXTS.iter().map(|&c| (c, Context::new())).collect(),
      reserved: BTreeMap::new(),
      boxes: BTreeMap::new(),
      system: System::new(),
      is_dead: false,
      steps: Rc::default(),
    }
  }
}

fn missing(what: &str) -> io::Error {
  io::Error::other(format!("the real system has no {what}"))
}

impl Replay {
  fn wait(&mut self, c: i64) -> Result {
    let system = &self.system;
    let context = self.contexts.get_mut(&c).ok_or_else(|| missing("such context"))?;
    context.place = match context.stops.recv_timeout(dilated(PATIENCE))? {
      | Stop::CallEnds => Place::Idle,
      | Stop::Execute { task, .. } if !system.mailboxes.iter().any(|(own, _)| Arc::as_ptr(own) as usize == task) => {
        let has_link = context.ran.as_ref().is_some_and(|(index, link)| system.is_kept_by_a_thread(*index, link));
        Place::FollowsUp { has_link }
      },
      | Stop::Execute { again, is_shut, .. } => {
        context.is_shut = is_shut;
        let named = match &context.place {
          | Place::InExecute { named, .. } if again => named.clone(),
          | _ => context.hands.take().and_then(|index| Some((MAILBOXES[index].to_string(), system.left(index)?))),
        };
        Place::InExecute { named, again, old: false }
      },
      | Stop::Receive(index) => {
        context.hands = Some(index);
        Place::InReceive(MAILBOXES[index].to_string())
      },
    };
    Ok(())
  }

  fn call(&mut self, c: i64, hands: Option<usize>, call: Task) -> Result {
    let context = self.contexts.get_mut(&c).ok_or_else(|| missing("such context"))?;
    context.hands = hands;
    context.calls.as_ref().expect("the replay is not over").send(call).map_err(|_| missing("thread to call"))?;
    self.wait(c)
  }

  fn call_system(&mut self, c: i64, hands: Option<usize>, call: impl FnOnce(&Executor) + Send + 'static) -> Result {
    let executor = Arc::clone(&self.system.executor);
    self.call(c, hands, Runnable::new(move || call(&executor)))
  }

  fn answer(&mut self, c: i64, answer: Answer) -> Result {
    let context = &self.contexts[&c];
    let named = if let Place::InExecute { named, .. } = &context.place { named.clone() } else { None };
    context.answer(answer)?;
    self.wait(c)?;
    if let (Some(ticket), Some(named)) = (self.system.tickets.taken(), named) {
      assert_eq!(ticket.data(), self.system.address(&named.0), "the executor gets the mailbox itself");
      let double = self.boxes.insert(named, ticket);
      assert!(double.is_none(), "two tickets for one run");
    }
    Ok(())
  }

  fn refuse_again(&mut self, c: i64) -> Result {
    while let Place::InExecute { again, .. } = self.contexts[&c].place {
      self.answer(c, Answer::Refuse)?;
      if again {
        break;
      }
    }
    Ok(())
  }

  /// Refuses the ticket that `c` asks the executor to take, at both times.
  fn refuse_ticket(&mut self, c: i64) -> Result {
    while let Place::FollowsUp { .. } = self.contexts[&c].place {
      self.answer(c, Answer::Refuse)?;
    }
    Ok(())
  }

  /// Puts an envelope into the list of the system, whose ticket the executor
  /// refuses twice. The slot keeps the ticket, and the envelope stays in the list,
  /// as the replay runs no ticket.
  fn park(&mut self, c: i64) -> Result {
    let actor = self.system.sender.clone();
    let envelope = Envelope::new(actor.clone(), Message::new("listed"), actor.no_sender());
    self.call_system(c, None, move |system| {
      let taken = system.manual.follow_up(system.manual.queue_envelope(envelope));
      assert!(taken.is_ok(), "the list takes the envelope");
    })?;
    self.refuse_ticket(c)
  }

  fn run_box(&mut self, c: i64, index: usize, ticket: Task) -> Result {
    let link = self.system.mailboxes[index].0.link().map(|link| (index, Arc::downgrade(&link)));
    self.contexts.get_mut(&c).ok_or_else(|| missing("such context"))?.ran = link;
    self.call(c, None, ticket)
  }

  fn send(&mut self, c: i64, index: usize) -> Result {
    let mailbox = &self.system.mailboxes[index].0;
    mailbox.enqueue(self.system.message()).map_err(|_| missing("open mailbox"))?;
    if let Some(run) = Mailbox::try_schedule(mailbox) {
      self.reserved.insert(c, (index, run));
    }
    Ok(())
  }

  fn see(&self) -> Seen {
    let system = &self.system;
    let executor = &system.executor;
    let open = !executor.routes_closed.load(Ordering::SeqCst);
    let place = |c: &i64| match (&self.contexts[c].place, self.reserved.get(c)) {
      | (Place::Idle, Some((index, _))) => Place::Reserved(MAILBOXES[*index].to_string()),
      | (Place::InExecute { again: true, .. }, _) if !open => Place::Idle,
      | (Place::InExecute { named, again, .. }, _) => {
        let old = open && self.contexts[c].is_shut.load(Ordering::SeqCst);
        Place::InExecute { named: named.clone(), again: *again, old }
      },
      | (place, _) => place.clone(),
    };
    let places: BTreeMap<i64, Place> = CONTEXTS.iter().map(|c| (*c, place(c))).collect();
    let receiving = |m: &str| places.values().filter(|place| **place == Place::InReceive(m.to_string())).count();
    Seen {
      mailboxes: (0..).zip(MAILBOXES).map(|(i, m)| (m.to_string(), system.see_mailbox(i, receiving(m)))).collect(),
      boxes: self.boxes.keys().cloned().collect(),
      shares: count(executor.reservations.live()),
      open,
      places,
    }
  }

  fn act(&mut self, step: &dyn StepView) -> Result {
    let c = pick_i64(step, "c")?;
    let mailbox = || -> Result<usize> {
      let m: String = pick_value(step, "m")?;
      Ok(MAILBOXES.iter().position(|name| *name == m).ok_or_else(|| missing("such mailbox"))?)
    };
    match step.action_taken() {
      | "Send" => self.send(c, mailbox()?),
      | "Submit" => {
        let (index, run) = self.reserved.remove(&c).ok_or_else(|| missing("such run"))?;
        self.call_system(c, Some(index), move |_| {
          run.hand_over();
        })
      },
      | "Accept" => self.answer(c, Answer::Take),
      | "Refuse" => self.answer(c, Answer::Refuse),
      | "RefuseAgain" => self.refuse_again(c),
      | "RunBox" => {
        let index = mailbox()?;
        let named = (MAILBOXES[index].to_string(), pick_i64(step, "n")?);
        let ticket = self.boxes.remove(&named).ok_or_else(|| missing("such box"))?;
        self.run_box(c, index, ticket)
      },
      | "Finish" => self.answer(c, Answer::Return(None)),
      | "Park" => self.park(c),
      | "FollowUp" if self.is_dead => self.refuse_ticket(c),
      | "FollowUp" => self.answer(c, Answer::Take),
      | "StopInRun" => {
        let Place::InReceive(m) = &self.contexts[&c].place else { return Err(missing("run to stop in").into()) };
        let index = MAILBOXES.iter().position(|name| name == m).expect("one of the two");
        self.answer(c, Answer::Return(Some(self.system.closes(index))))
      },
      | "Close" => self.call(c, None, self.system.closes(mailbox()?)),
      | "Shut" => self.call_system(c, None, |system| system.force_release()),
      | action => Err(io::Error::other(format!("unexpected action `{action}`")).into()),
    }
  }
}

impl ReplayDriver for Replay {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &[], nondet: &["lastStep"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.steps.borrow_mut().insert(String::from(step.action_taken()));
    match step.action_taken() {
      | "Init" => *self = Self { steps: Rc::clone(&self.steps), ..Self::default() },
      | "Rest" => {},
      | "Die" => {
        self.boxes.clear();
        self.is_dead = true;
      },
      | "Replace" => self.system.replace_executor()?,
      | _ => self.act(step)?,
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Observed {
  fn from_driver(replay: &Replay) -> Result<Self> {
    Ok(Self(replay.see()))
  }
}

fn directed(run: &str) -> TestRunner<TestConfig> {
  TestRunner {
    test_name: run.into(),
    gen_config: TestConfig {
      spec: SPEC.into(),
      main: Some(MAIN.into()),
      test: run.into(),
      max_samples: Some(1),
      seed: SEED.into(),
    },
  }
}

fn random(step: &str, max_samples: usize, max_steps: usize) -> TestRunner<RunConfig> {
  TestRunner {
    test_name: step.into(),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some(MAIN.into()),
      init: Some("replayInit".into()),
      step: Some(step.into()),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: resolve_seed(SEED),
    },
  }
}

fn refusal_directed(run: &str) -> TestRunner<TestConfig> {
  TestRunner {
    test_name: run.into(),
    gen_config: TestConfig {
      spec: REFUSAL_SPEC.into(),
      main: Some(REFUSAL_MAIN.into()),
      test: run.into(),
      max_samples: Some(1),
      seed: SEED.into(),
    },
  }
}

fn refusal_random(step: &str, max_samples: usize, max_steps: usize) -> TestRunner<RunConfig> {
  TestRunner {
    test_name: step.into(),
    gen_config: RunConfig {
      spec: REFUSAL_SPEC.into(),
      main: Some(REFUSAL_MAIN.into()),
      init: Some("replayInit".into()),
      step: Some(step.into()),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: resolve_seed(SEED),
    },
  }
}

fn turn_directed(run: &str) -> TestRunner<TestConfig> {
  TestRunner {
    test_name: run.into(),
    gen_config: TestConfig {
      spec: TURN_SPEC.into(),
      main: Some(TURN_MAIN.into()),
      test: run.into(),
      max_samples: Some(1),
      seed: SEED.into(),
    },
  }
}

fn turn_random(step: &str, max_samples: usize, max_steps: usize) -> TestRunner<RunConfig> {
  TestRunner {
    test_name: step.into(),
    gen_config: RunConfig {
      spec: TURN_SPEC.into(),
      main: Some(TURN_MAIN.into()),
      init: Some("replayInit".into()),
      step: Some(step.into()),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: resolve_seed(SEED),
    },
  }
}

const STEPS: [&str; 16] = [
  "Accept",
  "Close",
  "Die",
  "Finish",
  "FollowUp",
  "Init",
  "Park",
  "Refuse",
  "RefuseAgain",
  "Replace",
  "Rest",
  "RunBox",
  "Send",
  "Shut",
  "StopInRun",
  "Submit",
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn direct_run_matches_quint_spec() {
  for run in [
    "refusedTwiceTest",
    "closedLateTest",
    "closedBoxTest",
    "secondMessageTest",
    "lostBoxTest",
    "staleExecutorTest",
    "shutWithABoxTest",
    "shutInRunTest",
    "followUpTest",
    "followUpAfterStopTest",
    "followUpRefusedTest",
  ] {
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(directed(run)), Replay::default())
    } else {
      run_test(Replay::default(), directed(run))
    };
    if let Err(error) = replay_result {
      panic!("{run}: {error:#}");
    }
  }
  let steps = Rc::<RefCell<BTreeSet<String>>>::default();
  for config in [random("replayStep", 300, 40), random("replayMessages", 200, 60)] {
    let step = config.test_name.clone();
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(
        env!("CARGO_MANIFEST_DIR"),
        &config,
        Replay { steps: Rc::clone(&steps), ..Replay::default() },
      )
    } else {
      run_test(Replay { steps: Rc::clone(&steps), ..Replay::default() }, config)
    };
    if let Err(error) = replay_result {
      panic!("{step}: {error:#}");
    }
  }
  assert_eq!(*steps.borrow(), STEPS.map(String::from).into(), "the random traces take every step of the model");
}

fn waiting(state: &Observed) -> i64 {
  state.0.mailboxes["a"].waiting
}

fn shares(state: &Observed) -> i64 {
  state.0.shares
}

fn place(state: &Observed, c: i64) -> &Place {
  &state.0.places[&c]
}

/// The model keeps the run and the share of a box that the executor dropped.
fn keeps_run_of_lost_box(model: &Observed, real: &Observed) -> bool {
  (waiting(model), shares(model)) == (1, 1) && (waiting(real), shares(real)) == (0, 0)
}

/// The model gives up after the refusal of an executor that has been replaced.
/// The kernel asks the one that its dispatcher has now.
fn gives_up_on_stale_executor(model: &Observed, real: &Observed) -> bool {
  *place(model, 1) == Place::Idle && matches!(place(real, 1), Place::InExecute { again: true, old: false, .. })
}

/// The model leaves the executor in a mailbox that has closed.
fn keeps_link_after_close(model: &Observed, real: &Observed) -> bool {
  model.0.mailboxes["a"].linked && !real.0.mailboxes["a"].linked
}

/// The model shows an idle mailbox whose link is still with the thread. The
/// kernel has put it back by then.
fn is_idle_without_link(model: &Observed, real: &Observed) -> bool {
  let (model, real) = (&model.0.mailboxes["a"], &real.0.mailboxes["a"]);
  (model.scheduled, model.linked) == (Some(false), false) && (real.scheduled, real.linked) == (Some(false), true)
}

/// The model leaves the system after the run of the last message. The thread of the
/// kernel still hands the parked ticket over, although its mailbox is idle.
fn leaves_ticket_parked(model: &Observed, real: &Observed) -> bool {
  real.0.mailboxes["a"].scheduled == Some(false)
    && (place(model, 11), place(real, 11)) == (&Place::Idle, &Place::FollowsUp { has_link: true })
}

/// The model hands the parked ticket over without a reference to the link of its
/// own. The mailbox of the kernel has its link back, and the thread has another.
fn follows_up_without_link(model: &Observed, real: &Observed) -> bool {
  real.0.mailboxes["a"].linked
    && *place(model, 11) == Place::FollowsUp { has_link: false }
    && *place(real, 11) == Place::FollowsUp { has_link: true }
}

type Differs = fn(&Observed, &Observed) -> bool;

const CONTROLS: [(&str, &str, Differs); 15] = [
  ("refusedStaysScheduledTest", "RefuseAgain", |model, real| {
    model.0.mailboxes["a"].scheduled == Some(true) && real.0.mailboxes["a"].scheduled == Some(false)
  }),
  ("refusedKeepsNumberTest", "RefuseAgain", |model, real| waiting(model) == 1 && waiting(real) == 0),
  ("refusedLeavesTest", "RefuseAgain", |model, real| waiting(model) == 1 && waiting(real) == 0),
  ("noRecheckTest", "Submit", |model, real| waiting(model) == 1 && waiting(real) == 0),
  ("closeKeepsNumberTest", "Close", |model, real| waiting(model) == 1 && waiting(real) == 0),
  ("closeKeepsShareTest", "Close", |model, real| shares(model) == 1 && shares(real) == 0),
  ("closeKeepsLinkTest", "Close", keeps_link_after_close),
  ("boxRunsNothingTest", "RunBox", |model, real| waiting(model) == 1 && waiting(real) == 0),
  ("idleBeforeLinkBackTest", "Finish", is_idle_without_link),
  ("lostBoxKeepsRunTest", "Die", keeps_run_of_lost_box),
  ("staleGivesUpTest", "Refuse", gives_up_on_stale_executor),
  ("noLookAgainTest", "Finish", |model, real| {
    *place(model, 11) == Place::Idle && matches!(place(real, 11), Place::InExecute { again: false, .. })
  }),
  ("noFollowUpTest", "Finish", leaves_ticket_parked),
  ("followUpWithoutLinkTest", "Finish", follows_up_without_link),
  ("silentCloseTest", "Shut", |model, real| model.0.open && !real.0.open),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn direct_run_rejects_each_broken_protocol() {
  assert_all_rejected(CONTROLS.map(|(run, step, differs)| {
    rejected_as_named(run, Replay::default(), Some(step), differs, |replay| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(directed(run)), replay)
      } else {
        run_test(replay, directed(run))
      }
    })
  }));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn direct_run_refusal_matches_quint_spec() {
  for run in ["refusedAfterCloseTest", "refusedTwiceTest", "staleExecutorTest", "closedLateTest", "closedBoxTest"] {
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(refusal_directed(run)), Replay::default())
    } else {
      run_test(Replay::default(), refusal_directed(run))
    };
    if let Err(error) = replay_result {
      panic!("{run}: {error:#}");
    }
  }
  let config = refusal_random("replayStep", 50, 40);
  let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, Replay::default())
  } else {
    run_test(Replay::default(), config)
  };
  if let Err(error) = replay_result {
    panic!("replayStep: {error:#}");
  }
}

const REFUSAL_CONTROLS: [(&str, &str, Differs); 8] = [
  ("refusedStaysScheduledTest", "RefuseAgain", |model, real| {
    model.0.mailboxes["a"].scheduled == Some(true) && real.0.mailboxes["a"].scheduled == Some(false)
  }),
  ("refusedKeepsNumberTest", "RefuseAgain", |model, real| waiting(model) == 1 && waiting(real) == 0),
  ("refusedLeavesTest", "RefuseAgain", |model, real| waiting(model) == 1 && waiting(real) == 0),
  ("noRecheckTest", "Submit", |model, real| waiting(model) == 1 && waiting(real) == 0),
  ("closeKeepsNumberTest", "Close", |model, real| waiting(model) == 1 && waiting(real) == 0),
  ("closeKeepsShareTest", "Close", |model, real| shares(model) == 1 && shares(real) == 0),
  ("closeKeepsLinkTest", "Close", keeps_link_after_close),
  ("staleGivesUpTest", "Refuse", gives_up_on_stale_executor),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn direct_run_refusal_rejects_each_broken_protocol() {
  assert_all_rejected(REFUSAL_CONTROLS.map(|(run, step, differs)| {
    rejected_as_named(run, Replay::default(), Some(step), differs, |replay| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(refusal_directed(run)), replay)
      } else {
        run_test(replay, refusal_directed(run))
      }
    })
  }));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn direct_run_turn_matches_quint_spec() {
  for run in ["stopsInSecondRunTest", "secondMessageTest", "shutWithABoxTest"] {
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(turn_directed(run)), Replay::default())
    } else {
      run_test(Replay::default(), turn_directed(run))
    };
    if let Err(error) = replay_result {
      panic!("{run}: {error:#}");
    }
  }
  let config = turn_random("replayStep", 50, 40);
  let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, Replay::default())
  } else {
    run_test(Replay::default(), config)
  };
  if let Err(error) = replay_result {
    panic!("replayStep: {error:#}");
  }
}

const TURN_CONTROLS: [(&str, &str, Differs); 3] = [
  ("boxRunsNothingTest", "RunBox", |model, real| waiting(model) == 1 && waiting(real) == 0),
  ("idleBeforeLinkBackTest", "Finish", is_idle_without_link),
  ("noLookAgainTest", "Finish", |model, real| {
    *place(model, 11) == Place::Idle && matches!(place(real, 11), Place::InExecute { again: false, .. })
  }),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn direct_run_turn_rejects_each_broken_protocol() {
  assert_all_rejected(TURN_CONTROLS.map(|(run, step, differs)| {
    rejected_as_named(run, Replay::default(), Some(step), differs, |replay| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(turn_directed(run)), replay)
      } else {
        run_test(replay, turn_directed(run))
      }
    })
  }));
}
