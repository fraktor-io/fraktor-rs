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

//! Replays `specs/dispatcher_direct_run.qnt` on a real [`Executor`] whose
//! executor hands every ticket to the replay (#105).
//!
//! Each context of the model is a thread. It makes one call at a time and
//! stops at the places where the system calls out: in `execute` of the
//! executor and in `receive` of an actor. The replay then lets it go on as the
//! next step says, so every step of the trace runs the code the system runs.
//!
//! | step | what the real system does |
//! |---|---|
//! | `Send` | a message goes into the mailbox and `Mailbox::try_schedule` may win its run |
//! | `SendGuardian` | `ManualExecutor::submit` with work of no mailbox, up to `execute` |
//! | `Submit` | `ManualExecutor::submit` with the run, up to `execute` |
//! | `Accept`, `Refuse`, `RefuseAgain` | the executor takes the ticket, refuses it once, or twice |
//! | `RunBox`, `RunTicket` | a thread of the executor runs a ticket, up to `receive` |
//! | `Finish`, `StopInRun` | `receive` returns; the actor closes its mailbox first in `StopInRun` |
//! | `Close` | `Mailbox::close` and `ManualExecutor::take_runs_of`, as a stop calls them |
//! | `RequestEnd` | `reserve_termination`; the executor loses the ticket that lets the pool go on with the end |
//! | `Settle` | `settle_after_run` |
//! | `Shut` | a fatal close of the system while no run is active |
//! | `Die` | the executor loses every ticket it holds |
//!
//! Compared after every step, until the end begins: everything in [`Seen`].
//! From the end's beginning on the system stops its actors, which the model
//! leaves out, and nothing is compared any more.
//!
//! What a replay cannot show is what other threads do between two steps of one
//! call. These faults of the model need that, so the model alone runs them:
//!
//! | fault | what checks the real code |
//! |---|---|
//! | `storesOutsideTable` | `the_run_of_an_actor_outside_the_table_waits_in_the_list` |
//! | `closedLeavesNoBox` | `a_sender_whose_run_is_gone_still_hands_its_ticket_over` |
//! | `refusalByMailbox` | `a_refused_sender_takes_back_its_own_run_and_no_newer_one` |
//! | `gatherIgnoresClose` | `a_move_hands_back_the_run_of_a_closed_mailbox` |
//! | `gatherSplit` | `ManualExecutor::gather` takes and lists a run in one section of the list |
//!
//! `waiting_run_test.rs` lets a sender race with a close, with the end, and
//! with an executor that refuses.
//!
//! Excluded: a close from outside while the actor is in `receive`. The model
//! allows it only as `StopInRun`, because the message of the run counts as
//! received there.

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
  ptr, result,
  time::Duration,
};

use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution};
use portable_atomic::Ordering;
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;

use super::pooled_ticket_test::executor_on;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::calling_thread::ManualTask;
use crate::kernel::dispatch::mailbox::{Mailbox, MailboxRun};
use crate::kernel::dispatch::Throughput;
use crate::kernel::executor::actor_cell::ActorCell;
use crate::kernel::executor::executor_value::Executor;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{
  assert_all_rejected, dilated, pick_i64, pick_value, rejected_as_named, resolve_seed, ChannelBoundary, StdLockFactory,
};

use std::io;
use std::panic::resume_unwind;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Mutex;
use std::thread::{self, JoinHandle};
use std::thread_local;

const SPEC: &str = "../../crates/actor/bundle/specs/dispatcher_direct_run.qnt";
const MAIN: &str = "dispatcher_direct_run_replay";
const SEED: &str = "0x105";
const CONTEXTS: [i64; 5] = [1, 2, 3, 11, 12];
const MAILBOXES: [&str; 2] = ["a", "b"];
/// How the model's list names work of no mailbox.
const NO_MAILBOX: &str = "g";
/// How long a thread gets to its next stop.
const PATIENCE: Duration = Duration::from_secs(20);

type Task = Box<dyn FnOnce() + Send>;
/// The mailbox of a run and the number of the run, counted from the start of
/// the replay.
type Named = (String, i64);

/// Where a context stands between two steps.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Place {
  Idle,
  /// It has won the scheduled bit of a mailbox and still has the run.
  Reserved(String),
  /// In `execute` of the executor with a ticket: the run it names, unless
  /// that run was not left in its mailbox, and whether the executor has
  /// refused the ticket once.
  InExecute {
    named: Option<Named>,
    again: bool,
  },
  /// In `receive` of the actor of a mailbox.
  InReceive(String),
}

#[derive(Debug, PartialEq, Eq)]
struct SeenMailbox {
  closed: bool,
  /// `None` once the mailbox has closed. The bit means nothing then.
  scheduled: Option<bool>,
  /// The number of the run that waits in the mailbox, or 0.
  waiting: i64,
  /// The messages, with the one an actor is receiving.
  messages: i64,
}

/// What is compared after every step.
#[derive(Debug, PartialEq, Eq)]
struct Seen {
  mailboxes: BTreeMap<String, SeenMailbox>,
  /// `None` once the list has closed.
  list: Option<Vec<Named>>,
  /// The tickets the slot of the executor is owed, while the list is open.
  parked: Option<i64>,
  /// The tickets the executor holds: those of a run left in its mailbox, by
  /// its name, and how many others.
  boxes: BTreeSet<Named>,
  tickets: i64,
  /// The reservations of the live work, the guardians' included. The
  /// completion of the end waits for them.
  shares: i64,
  /// The active run frames.
  frames: i64,
  ending: bool,
  gathered: bool,
  open: bool,
  complete: bool,
  places: BTreeMap<i64, Place>,
}

/// What a step is compared by: nothing once the end has begun.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "Model")]
struct Observed(Option<Seen>);

#[derive(Deserialize)]
struct Model {
  s: ModelState,
  begun: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  sched: BTreeMap<String, bool>,
  closed: BTreeMap<String, bool>,
  waiting: BTreeMap<String, i64>,
  msgs: BTreeMap<String, i64>,
  list: Vec<ModelEntry>,
  boxes: BTreeSet<Named>,
  tickets: i64,
  parked: i64,
  shares: i64,
  ending: bool,
  gathered: bool,
  routes: bool,
  list_open: bool,
  frame: BTreeSet<i64>,
  pc: BTreeMap<i64, String>,
  at: BTreeMap<i64, String>,
  no: BTreeMap<i64, i64>,
}

#[derive(Deserialize)]
struct ModelEntry {
  m: String,
  n: i64,
}

impl ModelState {
  fn place(&self, c: i64) -> Place {
    let named = || (self.at[&c].clone(), self.no[&c]);
    match self.pc[&c].as_str() {
      | "idle" => Place::Idle,
      | "won" => Place::Reserved(self.at[&c].clone()),
      | "hand" => Place::InExecute { named: Some(named()), again: false },
      | "handT" | "unparks" => Place::InExecute { named: None, again: false },
      | "refused" | "refusedT" if !self.routes => Place::Idle,
      | "refused" => Place::InExecute { named: Some(named()), again: true },
      | "refusedT" => Place::InExecute { named: None, again: true },
      | "running" => Place::InReceive(self.at[&c].clone()),
      | other => panic!("a step of the replay ends at `{other}`"),
    }
  }
}

impl From<Model> for Observed {
  fn from(Model { s, begun }: Model) -> Self {
    if begun {
      return Self(None);
    }
    let seen = |m: &str| SeenMailbox {
      closed: s.closed[m],
      scheduled: (!s.closed[m]).then(|| s.sched[m]),
      waiting: s.waiting[m],
      messages: s.msgs[m],
    };
    // The real call has taken the ticket out of the slot before it hands it over.
    let taken_out = i64::from(s.pc.values().any(|pc| pc == "unparks"));
    Self(Some(Seen {
      mailboxes: MAILBOXES.iter().map(|&m| (m.to_string(), seen(m))).collect(),
      list: s.list_open.then(|| s.list.iter().map(|entry| (entry.m.clone(), entry.n)).collect()),
      parked: s.list_open.then_some(s.parked - taken_out),
      boxes: s.boxes.clone(),
      tickets: s.tickets,
      shares: s.shares,
      frames: count(s.frame.len()),
      ending: s.ending,
      gathered: s.gathered,
      open: s.routes,
      complete: !s.list_open && s.shares == 0,
      places: CONTEXTS.iter().map(|&c| (c, s.place(c))).collect(),
    }))
  }
}

fn count(n: usize) -> i64 {
  i64::try_from(n).expect("a small count")
}

/// Where a thread stops.
enum Stop {
  Execute { again: bool },
  Receive(usize),
  CallEnds,
}

/// How a stopped thread goes on.
enum Answer {
  /// The executor takes the ticket.
  Take,
  /// The executor takes the ticket and loses it.
  Lose,
  Refuse,
  /// `receive` makes the call, if there is one, and returns.
  Return(Option<Task>),
}

/// What a context's thread needs to stop.
struct Seat {
  stops: Sender<Stop>,
  answers: Receiver<Answer>,
  /// The address of the ticket the executor has just refused once.
  refused: Cell<usize>,
}

impl Seat {
  /// Stops until the replay answers. Once the replay is over nobody does,
  /// and the thread goes on by itself.
  fn stop(&self, at: Stop) -> Option<Answer> {
    self.stops.send(at).ok()?;
    self.answers.recv().ok()
  }
}

thread_local! {
  static SEAT: RefCell<Option<Seat>> = const { RefCell::new(None) };
}

/// The executor of the replay. A context that hands it a ticket stops; the
/// test's own thread, which starts the actors, does not. It keeps each ticket
/// it takes until the replay files it.
#[derive(Clone, Default)]
struct AskingExecutor(Arc<Mutex<VecDeque<Task>>>);

impl AskingExecutor {
  fn taken(&self) -> Option<Task> {
    self.0.lock().unwrap().pop_front()
  }
}

impl DispatcherExecutor for AskingExecutor {
  fn execute(&self, task: Task) -> result::Result<(), RejectedExecution> {
    let ticket = ptr::from_ref(&*task).cast::<()>() as usize;
    let answer = SEAT.with_borrow(|seat| {
      let Some(seat) = seat else { return Some(Answer::Take) };
      let again = seat.refused.take() == ticket;
      let answer = seat.stop(Stop::Execute { again });
      // Nobody asks a third time, and the next ticket may get the same address.
      if matches!(answer, Some(Answer::Refuse)) && !again {
        seat.refused.set(ticket);
      }
      answer
    });
    match answer {
      | Some(Answer::Refuse) => return Err(RejectedExecution::new(task)),
      | Some(Answer::Take) => self.0.lock().unwrap().push_back(task),
      | _ => drop(task),
    }
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for AskingExecutor {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

/// The actor of the mailbox with this index. It stops in every `receive`.
struct AskingActor(usize);

impl Actor for AskingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    let answer = SEAT.with_borrow(|seat| seat.as_ref()?.stop(Stop::Receive(self.0)));
    if let Some(Answer::Return(Some(call))) = answer {
      call();
    }
    Ok(())
  }
}

/// A context of the model: a thread that makes the calls it is given.
struct Context {
  calls: Option<Sender<Task>>,
  answers: Option<Sender<Answer>>,
  stops: Receiver<Stop>,
  thread: Option<JoinHandle<()>>,
  place: Place,
  /// The mailbox whose run the call hands over first, if it does. What it
  /// hands over after that are tickets the slot was owed.
  hands: Option<usize>,
}

impl Context {
  fn new() -> Self {
    let (calls, inbox) = channel::<Task>();
    let (answers, answered) = channel();
    let (stopped, stops) = channel();
    let thread = thread::spawn(move || {
      SEAT.set(Some(Seat { stops: stopped.clone(), answers: answered, refused: Cell::new(0) }));
      for call in inbox {
        call();
        stopped.send(Stop::CallEnds).expect("the replay waits for the end of a call");
      }
    });
    Self { calls: Some(calls), answers: Some(answers), stops, thread: Some(thread), place: Place::Idle, hands: None }
  }

  fn answer(&self, answer: Answer) -> Result {
    self.answers.as_ref().expect("the replay is not over").send(answer).map_err(|_| missing("thread to answer").into())
  }
}

impl Drop for Context {
  /// Lets the thread go on without stops until its call has ended.
  fn drop(&mut self) {
    drop(self.calls.take());
    drop(self.answers.take());
    let ended = self.thread.take().expect("one drop").join();
    if let (Err(failure), false) = (ended, thread::panicking()) {
      resume_unwind(failure);
    }
  }
}

/// The replayed system.
struct System {
  executor: Arc<Executor>,
  /// The mailboxes of the two actors, each with the number of runs that
  /// started its actor.
  mailboxes: Vec<(Arc<Mailbox<ActorCell>>, u64)>,
  tickets: AskingExecutor,
  sender: ActorRef,
}

impl System {
  fn new() -> Self {
    let tickets = AskingExecutor::default();
    let boundary = Arc::new(ChannelBoundary::new());
    // One message per run, as in the model.
    let executor =
      executor_on("DirectRun", &boundary, Arc::new(tickets.clone()), Throughput::new(1), Arc::new(StdLockFactory));
    let actors: Vec<ActorRef> = (0..MAILBOXES.len())
      .map(|index| executor.try_spawn_user(Props::new(move || AskingActor(index)), None).unwrap())
      .collect();
    while let Some(ticket) = tickets.taken() {
      ticket();
    }
    let mailboxes = actors
      .iter()
      .map(|actor| {
        let mailbox = executor.mailbox_of(actor).expect("the actor lives");
        let started = mailbox.last_run_for_replay().0;
        (mailbox, started)
      })
      .collect();
    Self { executor, mailboxes, tickets, sender: actors[0].no_sender() }
  }

  fn message(&self) -> Envelope {
    Envelope::without_recipient(Message::new("message"), self.sender.clone())
  }

  fn end_has_begun(&self) -> bool {
    self.executor.inner.with(|s| s.lifecycle.end().is_some())
  }

  /// Returns `number` of a run of the mailbox `index` as the model counts.
  fn counted(&self, index: usize, number: u64) -> i64 {
    i64::try_from(number - self.mailboxes[index].1).expect("a small number")
  }

  /// Returns the number of the run that waits in the mailbox `index`.
  fn waiting(&self, index: usize) -> Option<i64> {
    let (last, waits) = self.mailboxes[index].0.last_run_for_replay();
    waits.then(|| self.counted(index, last))
  }

  /// Returns the call that closes the mailbox `index` as a stop does.
  fn closes(&self, index: usize) -> Task {
    let (executor, mailbox) = (Arc::clone(&self.executor), Arc::clone(&self.mailboxes[index].0));
    Box::new(move || {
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
    }
  }

  fn see_list(&self) -> Option<Vec<Named>> {
    let name = |entry: Option<(usize, u64)>| {
      let Some((address, number)) = entry else { return (NO_MAILBOX.to_string(), 0) };
      let index = self.mailboxes.iter().position(|(mailbox, _)| Arc::as_ptr(mailbox) as usize == address);
      let index = index.expect("only the two actors have runs");
      (MAILBOXES[index].to_string(), self.counted(index, number))
    };
    self.executor.manual.list_for_replay().map(|list| list.into_iter().map(name).collect())
  }
}

/// Drives the contexts through the steps of a trace. The contexts come first,
/// so that their threads end before the system goes.
struct Replay {
  contexts: BTreeMap<i64, Context>,
  /// The runs that senders have won and not submitted yet.
  reserved: BTreeMap<i64, (usize, MailboxRun<ActorCell>)>,
  boxes: BTreeMap<Named, Task>,
  tickets: Vec<Task>,
  system: System,
  /// The steps seen so far, in all traces.
  steps: Rc<RefCell<BTreeSet<String>>>,
}

impl Default for Replay {
  fn default() -> Self {
    Self {
      contexts: CONTEXTS.iter().map(|&c| (c, Context::new())).collect(),
      reserved: BTreeMap::new(),
      boxes: BTreeMap::new(),
      tickets: Vec::new(),
      system: System::new(),
      steps: Rc::default(),
    }
  }
}

fn missing(what: &str) -> io::Error {
  io::Error::other(format!("the real system has no {what}"))
}

impl Replay {
  /// Waits for the next stop of `c` and records where it is.
  fn wait(&mut self, c: i64) -> Result {
    let system = &self.system;
    let context = self.contexts.get_mut(&c).ok_or_else(|| missing("such context"))?;
    context.place = loop {
      match context.stops.recv_timeout(dilated(PATIENCE))? {
        | Stop::CallEnds => break Place::Idle,
        // The model leaves out what the end does to its actors.
        | Stop::Execute { .. } if system.end_has_begun() => context.answer(Answer::Lose)?,
        | Stop::Receive(_) if system.end_has_begun() => context.answer(Answer::Return(None))?,
        | Stop::Execute { again } => {
          let named = match &context.place {
            | Place::InExecute { named, .. } if again => named.clone(),
            | _ => context.hands.take().and_then(|index| Some((MAILBOXES[index].to_string(), system.waiting(index)?))),
          };
          break Place::InExecute { named, again };
        },
        | Stop::Receive(index) => {
          context.hands = Some(index);
          break Place::InReceive(MAILBOXES[index].to_string());
        },
      }
    };
    Ok(())
  }

  /// Lets `c` make `call`, which hands the run of the mailbox `hands` over,
  /// if it names one.
  fn call(&mut self, c: i64, hands: Option<usize>, call: Task) -> Result {
    let context = self.contexts.get_mut(&c).ok_or_else(|| missing("such context"))?;
    context.hands = hands;
    context.calls.as_ref().expect("the replay is not over").send(call).map_err(|_| missing("thread to call"))?;
    self.wait(c)
  }

  /// [`call`](Self::call) with a call into the system.
  fn call_system(&mut self, c: i64, hands: Option<usize>, call: impl FnOnce(&Executor) + Send + 'static) -> Result {
    let executor = Arc::clone(&self.system.executor);
    self.call(c, hands, Box::new(move || call(&executor)))
  }

  /// Lets `c` go on and files the ticket the executor took from it.
  fn answer(&mut self, c: i64, answer: Answer) -> Result {
    let context = &self.contexts[&c];
    let named = if let Place::InExecute { named, .. } = &context.place { named.clone() } else { None };
    context.answer(answer)?;
    self.wait(c)?;
    match (self.system.tickets.taken(), named) {
      | (Some(ticket), Some(named)) => {
        let double = self.boxes.insert(named, ticket);
        assert!(double.is_none(), "two tickets for one run");
      },
      | (Some(ticket), None) => self.tickets.push(ticket),
      | (None, _) => {},
    }
    Ok(())
  }

  /// Refuses the ticket `c` hands over until it gives up: twice, or once if
  /// it has been refused already. A call that found no executor to ask again
  /// has ended by itself.
  fn refuse_again(&mut self, c: i64) -> Result {
    while let Place::InExecute { again, .. } = self.contexts[&c].place {
      self.answer(c, Answer::Refuse)?;
      if again {
        break;
      }
    }
    Ok(())
  }

  /// Lets `c` reserve the end. Outside every run the call also hands the pool
  /// a ticket that names no run, so that a thread goes on with the end (#2543).
  /// The model leaves out who drives the end (`guardian_stop.qnt` has that
  /// ticket), so the executor loses it.
  fn request_end(&mut self, c: i64) -> Result {
    self.call_system(c, None, |system| system.reserve_termination())?;
    if self.contexts[&c].place != (Place::InExecute { named: None, again: false }) {
      return Err(missing("ticket for the end").into());
    }
    self.answer(c, Answer::Lose)
  }

  fn send(&mut self, c: i64, index: usize) -> Result {
    let mailbox = &self.system.mailboxes[index].0;
    mailbox.enqueue(self.system.message()).map_err(|_| missing("open mailbox"))?;
    if let Some(run) = Mailbox::try_schedule(mailbox) {
      self.reserved.insert(c, (index, run));
    }
    Ok(())
  }

  fn see(&self) -> Option<Seen> {
    let system = &self.system;
    if system.end_has_begun() {
      return None;
    }
    let executor = &system.executor;
    let open = !executor.routes_closed.load(Ordering::SeqCst);
    let place = |c: &i64| match (&self.contexts[c].place, self.reserved.get(c)) {
      | (Place::Idle, Some((index, _))) => Place::Reserved(MAILBOXES[*index].to_string()),
      // A closed system asks no executor again, so no second try is seen.
      | (Place::InExecute { again: true, .. }, _) if !open => Place::Idle,
      | (place, _) => place.clone(),
    };
    let places: BTreeMap<i64, Place> = CONTEXTS.iter().map(|c| (*c, place(c))).collect();
    let receiving = |m: &str| places.values().filter(|place| **place == Place::InReceive(m.to_string())).count();
    let list = system.see_list();
    let (frames, gathered) = executor.inner.with(|s| (s.active_runs, s.runs_gathered));
    let parked = executor.manual.pool().expect("the system has an executor").parked_counts();
    Some(Seen {
      mailboxes: (0..).zip(MAILBOXES).map(|(i, m)| (m.to_string(), system.see_mailbox(i, receiving(m)))).collect(),
      parked: list.is_some().then(|| count(parked.iter().map(|(_, kept)| kept).sum())),
      list,
      boxes: self.boxes.keys().cloned().collect(),
      tickets: count(self.tickets.len()),
      shares: count(executor.reservations.live()),
      frames: count(frames),
      ending: executor.settle_attention.is_end_raised(),
      gathered,
      open,
      complete: executor.termination_future().is_completed(),
      places,
    })
  }

  fn act(&mut self, step: &Step) -> Result {
    let c = pick_i64(step, "c")?;
    let mailbox = || -> Result<usize> {
      let m: String = pick_value(step, "m")?;
      Ok(MAILBOXES.iter().position(|name| *name == m).ok_or_else(|| missing("such mailbox"))?)
    };
    match step.action_taken.as_str() {
      | "Send" => self.send(c, mailbox()?),
      | "SendGuardian" => {
        let work = ManualTask::Envelope(self.system.message());
        self.call_system(c, None, move |system| {
          system.manual.submit(work);
        })
      },
      | "Submit" => {
        let (index, run) = self.reserved.remove(&c).ok_or_else(|| missing("such run"))?;
        self.call_system(c, Some(index), move |system| {
          system.manual.submit(ManualTask::Run(run));
        })
      },
      | "Accept" => self.answer(c, Answer::Take),
      | "Refuse" => self.answer(c, Answer::Refuse),
      | "RefuseAgain" => self.refuse_again(c),
      | "RunBox" => {
        let named = (MAILBOXES[mailbox()?].to_string(), pick_i64(step, "n")?);
        let ticket = self.boxes.remove(&named).ok_or_else(|| missing("such box"))?;
        self.call(c, None, ticket)
      },
      | "RunTicket" => {
        let ticket = self.tickets.pop().ok_or_else(|| missing("ticket"))?;
        self.call(c, None, ticket)
      },
      | "Finish" => self.answer(c, Answer::Return(None)),
      | "StopInRun" => {
        let Place::InReceive(m) = &self.contexts[&c].place else { return Err(missing("run to stop in").into()) };
        let index = MAILBOXES.iter().position(|name| name == m).expect("one of the two");
        self.answer(c, Answer::Return(Some(self.system.closes(index))))
      },
      | "Close" => self.call(c, None, self.system.closes(mailbox()?)),
      | "RequestEnd" => self.request_end(c),
      | "Settle" => self.call_system(c, None, |system| system.settle_after_run()),
      | "Shut" => self.call_system(c, None, |system| {
        system.mark_fatal();
        Executor::lend(system, |_| ());
      }),
      | action => Err(io::Error::other(format!("unexpected action `{action}`")).into()),
    }
  }
}

impl Driver for Replay {
  type State = Observed;

  fn config() -> DriverConfig {
    DriverConfig { state: &[], nondet: &["lastStep"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    self.steps.borrow_mut().insert(step.action_taken.clone());
    match step.action_taken.as_str() {
      | "Init" => *self = Self { steps: Rc::clone(&self.steps), ..Self::default() },
      | "Rest" => {},
      | "Die" => {
        self.boxes.clear();
        self.tickets.clear();
      },
      | _ => self.act(step)?,
    }
    Ok(())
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

const STEPS: [&str; 17] = [
  "Accept",
  "Close",
  "Die",
  "Finish",
  "Init",
  "Refuse",
  "RefuseAgain",
  "RequestEnd",
  "Rest",
  "RunBox",
  "RunTicket",
  "Send",
  "SendGuardian",
  "Settle",
  "Shut",
  "StopInRun",
  "Submit",
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn direct_run_matches_quint_spec() {
  for run in [
    "refusedTwiceTest",
    "refusedLateTest",
    "closedLateTest",
    "closedBoxTest",
    "movedRunTest",
    "wonRunTest",
    "guardianWorkTest",
    "lostBoxTest",
    "secondMessageTest",
    "parkedTicketTest",
    "shutWithABoxTest",
  ] {
    if let Err(error) = run_test(Replay::default(), directed(run)) {
      panic!("{run}: {error:#}");
    }
  }
  let steps = Rc::<RefCell<BTreeSet<String>>>::default();
  for config in [random("replayStep", 300, 40), random("replayMessages", 200, 60)] {
    let step = config.test_name.clone();
    if let Err(error) = run_test(Replay { steps: Rc::clone(&steps), ..Replay::default() }, config) {
      panic!("{step}: {error:#}");
    }
  }
  assert_eq!(*steps.borrow(), STEPS.map(String::from).into(), "the random traces take every step of the model");
}

/// The number that waits in mailbox `a`, or 0.
fn waiting(state: &Observed) -> i64 {
  state.0.as_ref().map_or(0, |seen| seen.mailboxes["a"].waiting)
}

fn shares(state: &Observed) -> Option<i64> {
  state.0.as_ref().map(|seen| seen.shares)
}

fn list(state: &Observed) -> Option<&[Named]> {
  state.0.as_ref()?.list.as_deref()
}

fn place(state: &Observed, c: i64) -> Option<&Place> {
  Some(&state.0.as_ref()?.places[&c])
}

type Differs = fn(&Observed, &Observed) -> bool;

/// The schedules on which a broken protocol and the real code part: the run of
/// the broken model, the step at which they do, and how the two states differ.
const CONTROLS: [(&str, &str, Differs); 17] = [
  ("refusedStaysScheduledTest", "RefuseAgain", |model, real| {
    let bit = |state: &Observed| state.0.as_ref().and_then(|seen| seen.mailboxes["a"].scheduled);
    bit(model) == Some(true) && bit(real) == Some(false)
  }),
  ("refusedKeepsNumberTest", "RefuseAgain", |model, real| waiting(model) == 1 && waiting(real) == 0),
  ("refusedLeavesTest", "RefuseAgain", |model, real| waiting(model) == 1 && waiting(real) == 0),
  ("closedLeavesTheEndTest", "RefuseAgain", |model, real| model.0.is_some() && real.0.is_none()),
  ("noRecheckTest", "Submit", |model, real| waiting(model) == 1 && waiting(real) == 0),
  ("closeKeepsNumberTest", "Close", |model, real| waiting(model) == 1 && waiting(real) == 0),
  ("closeKeepsShareTest", "Close", |model, real| shares(model) == Some(1) && shares(real) == Some(0)),
  ("guardianUncountedTest", "SendGuardian", |model, real| shares(model) == Some(0) && shares(real) == Some(1)),
  ("decidesByListTest", "Settle", |model, real| model.0.is_none() && shares(real) == Some(1)),
  ("loserLeavesTest", "RunBox", |model, real| {
    place(model, 11) == Some(&Place::Idle) && place(real, 11) == Some(&Place::InReceive("a".into()))
  }),
  ("loserRunsTest", "RunBox", |model, real| {
    list(model).is_some_and(|list| list.len() == 1) && list(real).is_some_and(<[Named]>::is_empty)
  }),
  ("listNumbersTest", "Settle", |model, real| {
    list(model) == Some(&[("a".into(), 1)]) && list(real) == Some(&[("a".into(), 2)])
  }),
  ("boxOwnsRunTest", "Submit", |model, real| waiting(model) == 0 && waiting(real) == 1),
  ("noLookAgainTest", "Finish", |model, real| {
    place(model, 11) == Some(&Place::Idle) && matches!(place(real, 11), Some(Place::InExecute { again: false, .. }))
  }),
  ("directSkipsParkedTest", "Accept", |model, real| {
    place(model, 1) == Some(&Place::Idle) && place(real, 1) == Some(&Place::InExecute { named: None, again: false })
  }),
  ("silentCloseTest", "Shut", |model, real| {
    let ending = |state: &Observed| state.0.as_ref().map(|seen| seen.ending);
    ending(model) == Some(false) && ending(real) == Some(true)
  }),
  ("closeSkipsMoveTest", "Shut", |model, real| {
    let gathered = |state: &Observed| state.0.as_ref().map(|seen| seen.gathered);
    gathered(model) == Some(false) && gathered(real) == Some(true)
  }),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn direct_run_rejects_each_broken_protocol() {
  assert_all_rejected(CONTROLS.map(|(run, step, differs)| {
    rejected_as_named(run, Replay::default(), Some(step), differs, |replay| run_test(replay, directed(run)))
  }));
}
