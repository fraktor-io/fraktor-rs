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

//! Actors that report what they see over channels and do what a replay tells them.

use std::{
  collections::VecDeque,
  io,
  num::NonZeroUsize,
  result,
  sync::{
    mpsc::{self, Receiver, SendError, Sender},
    Arc,
  },
  thread::{self, ThreadId},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{
  condvar::CondvarSignalFactory,
  thread_pool::{ForkJoinExecutorFactory, ThreadPoolExecutorFactory},
  SenderThreadTrampoline,
};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dead_letter::DeadLetter,
    dispatch_settings::DispatchSettings,
    setup::ActorSystemSetup,
    supervision::{ActorError, Directive, SupervisorStrategy},
    Actor, ActorContext, Props, Terminated,
  },
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  event::EventClass,
  message::Message,
};
use fraktor_actor_port::DispatcherExecutorFactory;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use quint_connect::Result;

use crate::activity::{Activity, CountingFactory};

/// The limit for something that has to happen, also in the replay of a broken spec. It only ends a
/// test that would hang, so it decides no result.
const LIMIT: Duration = Duration::from_secs(60);

/// Kind of threads that run the actors.
#[derive(Clone, Copy)]
pub(crate) enum Pool {
  ForkJoin,
  ThreadPool,
}

impl Pool {
  pub(crate) fn factory(self, threads: usize, activity: &Arc<Activity>) -> Arc<dyn DispatcherExecutorFactory> {
    let size = NonZeroUsize::new(threads).expect("a pool has a thread");
    let pool: Arc<dyn DispatcherExecutorFactory> = match self {
      | Self::ForkJoin => Arc::new(ForkJoinExecutorFactory::new(size)),
      | Self::ThreadPool => Arc::new(ThreadPoolExecutorFactory::new(size)),
    };
    Arc::new(CountingFactory { pool, threads, activity: activity.clone() })
  }

  /// A table whose default dispatcher has enough threads for every handler and decision that a
  /// replay holds back at the same time.
  pub(crate) fn dispatchers(self, activity: &Arc<Activity>) -> Dispatchers {
    // The internal dispatcher would else get a pool that nobody counts.
    Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, self.factory(6, activity), Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, self.factory(2, activity), Throughput::new(5))
  }
}

/// The `nth` message with the label `name`.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Work {
  pub(crate) name: String,
  pub(crate) nth: i64,
}

/// What a handler does next.
pub(crate) enum Command {
  Return,
  Fail,
  StopItself,
}

/// Answers one thread that waits for the replay.
pub(crate) struct Answers<T> {
  sender: Sender<T>,
  thread: ThreadId,
  activity: Arc<Activity>,
}

impl<T> Answers<T> {
  /// Makes the way to answer the current thread.
  fn channel(activity: &Arc<Activity>) -> (Self, Receiver<T>) {
    let (sender, receiver) = mpsc::channel();
    (Self { sender, thread: thread::current().id(), activity: activity.clone() }, receiver)
  }

  pub(crate) fn send(&self, answer: T) -> result::Result<(), SendError<T>> {
    self.activity.answers(self.thread);
    self.sender.send(answer)
  }
}

/// Something an actor of the system has shown.
pub(crate) enum Event {
  /// A handler has begun. It waits for `control`, and returns when that is dropped.
  Began { actor: ActorRef, work: Work, control: Answers<Command> },
  /// A handler is about to return or to fail.
  Ended,
  /// A dead letter has been published.
  Letter { recipient: ActorRef, work: Work },
  /// The watcher has been told that `actor` stopped.
  Stopped { actor: ActorRef },
}

/// An [`Event`] that the replay has not taken yet.
pub(crate) enum Shown {
  Began(ActorRef, Work),
  Letter(Work),
  Stopped,
}

/// Progress of the replay itself, which is not part of an observation.
pub(crate) enum Note {
  Child(ActorRef),
  Done,
}

/// A supervisor that waits for the decision about `child`.
pub(crate) struct Decision {
  child: ActorRef,
  answer: Answers<Directive>,
}

impl Decision {
  pub(crate) fn answer(&self, directive: Directive) -> Result<()> {
    Ok(self.answer.send(directive)?)
  }
}

/// Where the actors send their reports.
#[derive(Clone)]
pub(crate) struct Reports {
  activity: Arc<Activity>,
  events: Sender<(ThreadId, Event)>,
  notes: Sender<Note>,
  decisions: Sender<Decision>,
}

impl Reports {
  // Nobody reads a report after the end of a walk.
  fn event(&self, event: Event) {
    self.events.send((thread::current().id(), event)).ok();
  }

  pub(crate) fn note(&self, note: Note) {
    self.notes.send(note).ok();
  }

  /// A strategy that asks the replay for each decision and stops the child when the walk has ended.
  pub(crate) fn asking_strategy(&self) -> SupervisorStrategy {
    let reports = self.clone();
    SupervisorStrategy::one_for_one(1_000).with_logging_enabled(false).with_decider(move |child, _| {
      let (answer, decision) = Answers::channel(&reports.activity);
      reports.decisions.send(Decision { child: child.clone(), answer }).ok();
      reports.activity.waits_for_answer();
      decision.recv().unwrap_or(Directive::Stop)
    })
  }
}

/// Handles one [`Work`] at a time, as the replay tells it.
pub(crate) struct Worker(Reports);

impl Worker {
  pub(crate) fn props(reports: &Reports) -> Props {
    let reports = reports.clone();
    Props::new(move || Self(reports.clone()))
  }
}

impl Actor for Worker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    let Some(work) = message.downcast_ref::<Work>() else { return Ok(()) };
    let actor = context.self_ref();
    let (control, commands) = Answers::channel(&self.0.activity);
    self.0.event(Event::Began { actor: actor.clone(), work: work.clone(), control });
    loop {
      self.0.activity.waits_for_answer();
      match commands.recv() {
        | Ok(Command::Return) => {
          self.0.event(Event::Ended);
          return Ok(());
        },
        | Ok(Command::Fail) => {
          self.0.event(Event::Ended);
          return Err(ActorError::message("the replay lets this handler fail"));
        },
        | Ok(Command::StopItself) => {
          context.stop(&actor);
          self.0.note(Note::Done);
        },
        | Err(_) => return Ok(()),
      }
    }
  }
}

/// Asks an actor to watch `0`.
pub(crate) struct Watch(pub(crate) ActorRef);

struct Watcher(Reports);

impl Actor for Watcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(Watch(target)) = message.downcast_ref::<Watch>() {
      context.watch(target);
      self.0.note(Note::Done);
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.0.event(Event::Stopped { actor: terminated.target().clone() });
    }
    Ok(())
  }
}

/// A system whose threads run its actors, with a watcher and a listener for dead letters.
pub(crate) struct House {
  events: Receiver<(ThreadId, Event)>,
  /// What arrived before the replay asked for it.
  early: VecDeque<Event>,
  notes: Receiver<Note>,
  decisions: Receiver<Decision>,
  open_decisions: Vec<Decision>,
  activity: Arc<Activity>,
  limit: Duration,
  pub(crate) reports: Reports,
  watcher: ActorRef,
  pub(crate) system: ActorSystem,
}

impl House {
  /// A system that publishes a dead letter on the thread that raises it, as Pekko does. A user has
  /// to ask for that, see `dead_letter_order.rs`.
  /// `activity` counts the runs of the pools in `dispatchers`.
  pub(crate) fn open(dispatchers: Dispatchers, settings: DispatchSettings, activity: Arc<Activity>) -> Self {
    let house = Self::with_default_publication(dispatchers, settings, activity);
    house.system.set_dead_letter_trampoline(Arc::new(SenderThreadTrampoline::new()));
    house
  }

  pub(crate) fn with_default_publication(
    dispatchers: Dispatchers,
    settings: DispatchSettings,
    activity: Arc<Activity>,
  ) -> Self {
    let (event_sender, events) = mpsc::channel();
    let (note_sender, notes) = mpsc::channel();
    let (decision_sender, decisions) = mpsc::channel();
    let reports =
      Reports { activity: activity.clone(), events: event_sender, notes: note_sender, decisions: decision_sender };
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(dispatchers)
      .with_setup(settings);
    let mut system = ActorSystem::with_setup("mailbox-contract", Arc::new(ChannelBoundary::new()), setup);
    let letters = reports.clone();
    let listener = system.function_ref("letters", move |_, message| {
      let Some(letter) = message.downcast_ref::<DeadLetter>() else { return };
      let Some(work) = letter.message().downcast_ref::<Work>() else { return };
      letters.event(Event::Letter { recipient: letter.recipient().clone(), work: work.clone() });
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
    let watching = reports.clone();
    let watcher = system.actor_of(Props::new(move || Watcher(watching.clone())));
    Self {
      events,
      early: VecDeque::new(),
      notes,
      decisions,
      open_decisions: Vec::new(),
      activity,
      limit: TestTimeFactor::from_env().dilated(LIMIT),
      reports,
      watcher,
      system,
    }
  }

  /// Returns once the watcher watches `actor`.
  pub(crate) fn watch(&self, actor: &ActorRef) -> Result<()> {
    self.watcher.tell(Watch(actor.clone()), actor.no_sender());
    self.done()
  }

  /// Returns once only the replay can make the system go on. What the system shows by itself has
  /// been reported by then, so an event that has not come never comes.
  pub(crate) fn await_rest(&self) -> Result<()> {
    self.activity.await_rest(self.limit)
  }

  fn checked((thread, event): (ThreadId, Event)) -> Event {
    // A dead letter for a full mailbox is published by the sender, which can be the replay.
    let by_actor = !matches!(event, Event::Letter { .. });
    assert!(!by_actor || thread != thread::current().id(), "an actor ran on the thread of the replay");
    event
  }

  /// Waits for an event that has to come while the system is not at rest.
  pub(crate) fn next_event(&mut self) -> Result<Event> {
    if let Some(event) = self.early.pop_front() {
      return Ok(event);
    }
    Ok(Self::checked(self.events.recv_timeout(self.limit)?))
  }

  /// Returns the next event that has been reported, or `None` without waiting.
  pub(crate) fn reported_event(&mut self) -> Option<Event> {
    self.early.pop_front().or_else(|| self.events.try_recv().ok().map(Self::checked))
  }

  /// Keeps what the system at rest has reported.
  pub(crate) fn collect_events(&mut self) -> Result<()> {
    self.await_rest()?;
    self.early.extend(self.events.try_iter().map(Self::checked));
    Ok(())
  }

  /// Returns what has been reported and not taken. The end of a handler does not count, because the
  /// replay asks for each one.
  pub(crate) fn early_events(&self) -> Vec<Shown> {
    let shown = |event: &Event| match event {
      | Event::Began { actor, work, .. } => Some(Shown::Began(actor.clone(), work.clone())),
      | Event::Letter { work, .. } => Some(Shown::Letter(work.clone())),
      | Event::Stopped { .. } => Some(Shown::Stopped),
      | Event::Ended => None,
    };
    self.early.iter().filter_map(shown).collect()
  }

  /// Returns the first event of the system at rest that `wanted` accepts, and keeps the others.
  pub(crate) fn pick_event(&mut self, wanted: impl Fn(&Event) -> bool) -> Result<Option<Event>> {
    self.collect_events()?;
    let position = self.early.iter().position(wanted);
    Ok(position.and_then(|position| self.early.remove(position)))
  }

  /// Returns once the watcher has been told that `actor` stopped.
  pub(crate) fn await_stop(&mut self, actor: &ActorRef) -> Result<()> {
    match self.pick_event(|event| matches!(event, Event::Stopped { actor: stopped } if stopped == actor))? {
      | Some(_) => Ok(()),
      | None => Err(io::Error::other(format!("the watcher never heard that {actor:?} stopped")).into()),
    }
  }

  /// Returns the letters that the system at rest has published since the last call.
  pub(crate) fn letters(&mut self) -> Result<Vec<(ActorRef, Work)>> {
    let mut letters = Vec::new();
    while let Some(Event::Letter { recipient, work }) =
      self.pick_event(|event| matches!(event, Event::Letter { .. }))?
    {
      letters.push((recipient, work));
    }
    Ok(letters)
  }

  pub(crate) fn done(&self) -> Result<()> {
    match self.notes.recv_timeout(self.limit)? {
      | Note::Done => Ok(()),
      | Note::Child(child) => panic!("the replay does not expect the new actor {child:?}"),
    }
  }

  pub(crate) fn child(&self) -> Result<ActorRef> {
    match self.notes.recv_timeout(self.limit)? {
      | Note::Child(child) => Ok(child),
      | Note::Done => panic!("the replay expects a new actor"),
    }
  }

  /// Returns the next supervisor that waits for a decision.
  pub(crate) fn decision(&self) -> Result<Decision> {
    Ok(self.decisions.recv_timeout(self.limit)?)
  }

  /// Returns once the supervisor of `child` waits for a decision about it.
  pub(crate) fn await_failure(&mut self, child: &ActorRef) -> Result<()> {
    let decision = self.decision()?;
    assert_eq!(decision.child, *child);
    self.open_decisions.push(decision);
    Ok(())
  }

  pub(crate) fn decide(&mut self, child: &ActorRef, directive: Directive) -> Result<()> {
    let position = self.open_decisions.iter().position(|decision| decision.child == *child);
    self.open_decisions.remove(position.expect("the child has failed")).answer(directive)
  }
}
