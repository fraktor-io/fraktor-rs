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

//! Replays the Quint traces of `temporary_reply.qnt` through the reply
//! addresses of asks and of scatter-gather routers.

use alloc::{boxed::Box, format, string::ToString, vec, vec::Vec};
use core::time::Duration;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::error::ActorKilledError;
use crate::kernel::actor::error::IllegalStateException;
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::actor::Status;
use crate::kernel::actor::Terminated;
use crate::kernel::event::EventClass;
use crate::kernel::executor::{ScatterGatherTimeoutKey, SharedTables};
use crate::kernel::message::Message;
use crate::kernel::pattern::{AskError, AskFuture};
use crate::kernel::routing::router_config::PoolKind;
use crate::kernel::routing::router_config::RouterConfig;
use crate::kernel::routing::{
  management::AddRoutee, scatter_gather::ScatterGatherFirstCompletedRoutingLogic, AskTimeoutException, Routee, Router,
  TimeoutException,
};
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::tests::{assert_rejects_run_mutants, pick_i64, RunMutant};
use fraktor_actor_port::Clock;

use crate::kernel::actor::supervision::ActorError;
use core::error;
use core::iter;
use core::mem;
use core::result;
struct ManualClock(Mutex<Duration>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock()
  }
}

enum ReplyCommand {
  Watch(ActorRef),
  Unwatch(ActorRef),
  Stop(ActorRef),
}

struct ReplyAt {
  clock: Arc<ManualClock>,
  now: Duration,
}

/// The asked actor, and the watcher of the reply address it was asked from.
/// It records the reply address and the `Terminated` notices it gets.
struct Probe {
  asked: Arc<Mutex<Option<(ActorRef, ActorRef)>>>,
  notices: Arc<Mutex<Vec<Terminated>>>,
}

impl Actor for Probe {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(reply) = message.downcast_ref::<ReplyAt>() {
      *reply.clock.0.lock() = reply.now;
      context.sender().tell("reply", context.self_ref());
    } else if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.notices.lock().push(notice.clone());
    } else if let Some(command) = message.downcast_ref::<ReplyCommand>() {
      match command {
        | ReplyCommand::Watch(target) => drop(context.watch(target)?),
        | ReplyCommand::Unwatch(target) => drop(context.unwatch(target)),
        | ReplyCommand::Stop(target) => context.stop(target),
      }
    } else {
      *self.asked.lock() = Some((context.self_ref(), context.sender()));
    };
    Ok(())
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Kind {
  Ask,
  Gather,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Layout {
  Local,
  RemoteRoutee,
  RemoteDeadline,
  MultiRoutee,
  Unqueryable,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  Pending,
  Replied,
  Failed,
  TimedOut,
  NoRoutees,
  Stopped,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ReplyState {
  kind: Kind,
  layout: Layout,
  now: u64,
  deadline: u64,
  timer_key: u64,
  outcome: Outcome,
  replies: usize,
  watching: bool,
  notices: usize,
  system_terminated: bool,
  deadline_system_terminated: bool,
  ask_dead_letters: usize,
  routee1_pending: bool,
  routee2_pending: bool,
  winner: u64,
  gather_dead_letters: usize,
}

fn shared_of(system: &ActorSystem) -> Result<Arc<SharedTables>> {
  system
    .dead_letters()
    .dead_letters_owner()
    .and_then(Weak::upgrade)
    .ok_or_else(|| IllegalStateException::new("the system's tables are missing".into()).into())
}

fn is_stopped(cause: &(dyn error::Error + Send + Sync + 'static)) -> bool {
  cause.downcast_ref::<ActorKilledError>().is_some_and(|stopped| stopped.message() == "Stopped")
}

fn is_reply_failure(cause: &(dyn error::Error + Send + Sync + 'static)) -> bool {
  cause.downcast_ref::<IllegalStateException>().is_some_and(|failure| failure.to_string() == "reply failure")
}

fn probe_props(asked: &Arc<Mutex<Option<(ActorRef, ActorRef)>>>, notices: &Arc<Mutex<Vec<Terminated>>>) -> Props {
  let asked = asked.clone();
  let notices = notices.clone();
  Props::new(move || Probe { asked: asked.clone(), notices: notices.clone() })
}

fn recorder(system: &mut ActorSystem, replies: &Arc<Mutex<Vec<Message>>>) -> ActorRef {
  let replies = replies.clone();
  system.function_ref("replies", move |_: Option<&ActorRef>, message: Message| replies.lock().push(message))
}

/// An ask without a deadline to a probe, piped to a recorder. The probe
/// watches the reply address.
struct AskFixture {
  system: ActorSystem,
  shared: Arc<SharedTables>,
  responder: ActorRef,
  replier: ActorRef,
  future: AskFuture,
  replies: Arc<Mutex<Vec<Message>>>,
  notices: Arc<Mutex<Vec<Terminated>>>,
  /// The dead letters whose message is a reply to the address.
  dead_replies: Arc<Mutex<usize>>,
}

impl AskFixture {
  fn start() -> Result<Self> {
    let mut system = ActorSystem::new("TemporaryReplyAskMBT", Arc::new(ChannelBoundary::new()));
    let shared = shared_of(&system)?;
    let dead_replies = Arc::new(Mutex::new(0_usize));
    let dead_recorder = system.function_ref("deadReplies", {
      let dead_replies = dead_replies.clone();
      move |_, message: Message| {
        let is_dead_reply = message.downcast_ref::<DeadLetter>().is_some_and(|letter| {
          letter.message().downcast_ref::<&str>() == Some(&"reply")
            || cause_of(letter.message()).is_some_and(is_reply_failure)
        });
        if is_dead_reply {
          *dead_replies.lock() += 1;
        }
      }
    });
    if !system.event_stream().subscribe(Some(dead_recorder), EventClass::of::<DeadLetter>()) {
      return Err(IllegalStateException::new("the dead letter recorder did not subscribe".into()).into());
    }
    let asked = Arc::new(Mutex::new(None));
    let notices = Arc::new(Mutex::new(Vec::new()));
    let responder = system.actor_of(probe_props(&asked, &notices));
    let replies = Arc::new(Mutex::new(Vec::new()));
    let asker = recorder(&mut system, &replies);
    let future = responder.ask("question");
    future.pipe_to(asker);
    system.run_until_idle();
    let replier = asked
      .lock()
      .take()
      .map(|(_, replier)| replier)
      .ok_or_else(|| IllegalStateException::new("ask was not delivered".into()))?;
    Ok(Self { system, shared, responder, replier, future, replies, notices, dead_replies })
  }

  fn command(&self, command: ReplyCommand) {
    self.responder.tell(command, self.system.dead_letters());
  }

  fn step(&mut self, action: &str) -> Result {
    match action {
      | "Reply" => self.replier.tell("reply", self.responder.clone()),
      | "ReplyFailure" => {
        self.replier.tell(Status::failure(IllegalStateException::new("reply failure".into())), self.responder.clone());
      },
      | "Watch" => self.command(ReplyCommand::Watch(self.replier.clone())),
      | "Unwatch" => self.command(ReplyCommand::Unwatch(self.replier.clone())),
      | "StopFromSystem" => self.system.stop(&self.replier),
      | "StopFromContext" => self.command(ReplyCommand::Stop(self.replier.clone())),
      | other => return Err(IllegalStateException::new(format!("unexpected ask action {other}")).into()),
    }
    self.system.run_until_idle();
    Ok(())
  }

  fn state(&self) -> Result<ReplyState> {
    if self.system.is_terminated() {
      return Err(IllegalStateException::new("stopping the reply address terminated the system".into()).into());
    }
    let outcome = match self.future.try_await_result(Duration::ZERO) {
      | Err(AskError::WaitTimedOut) => Outcome::Pending,
      | Ok(message) if message.downcast_ref::<&str>() == Some(&"reply") => Outcome::Replied,
      | Err(AskError::Failed(cause)) if is_reply_failure(cause.as_ref()) => Outcome::Failed,
      | Err(AskError::Failed(cause)) if is_stopped(cause.as_ref()) => Outcome::Stopped,
      | other => return Err(IllegalStateException::new(format!("unexpected ask result {other:?}")).into()),
    };
    let replies = self.replies.lock();
    let expected_payload = |message: &Message| match outcome {
      | Outcome::Replied => message.downcast_ref::<&str>() == Some(&"reply"),
      | Outcome::Failed => cause_of(message).is_some_and(is_reply_failure),
      | Outcome::Stopped => message.downcast_ref::<Status>().and_then(Status::cause).is_some_and(is_stopped),
      | _ => false,
    };
    if !replies.iter().all(expected_payload) {
      return Err(IllegalStateException::new(format!("unexpected piped replies {replies:?}")).into());
    }
    let notices = checked_notices(&self.notices, Some(&self.replier))?;
    Ok(ReplyState {
      kind: Kind::Ask,
      layout: Layout::Local,
      now: 0,
      deadline: 0,
      timer_key: 0,
      outcome,
      replies: replies.len(),
      watching: self.shared.is_watching(&self.responder, &self.replier),
      notices,
      system_terminated: false,
      deadline_system_terminated: false,
      ask_dead_letters: *self.dead_replies.lock(),
      routee1_pending: false,
      routee2_pending: false,
      winner: 0,
      gather_dead_letters: 0,
    })
  }
}

/// The notices of `notices`, each of which must tell of `replier`.
fn checked_notices(notices: &Mutex<Vec<Terminated>>, replier: Option<&ActorRef>) -> Result<usize> {
  let notices = notices.lock();
  for notice in notices.iter() {
    if replier.is_none_or(|replier| notice.target() != replier)
      || !notice.existence_confirmed()
      || notice.address_terminated()
    {
      return Err(IllegalStateException::new(format!("unexpected DeathWatch notification: {notice:?}")).into());
    }
  }
  Ok(notices.len())
}

struct RaceProbe {
  asked: Arc<Mutex<Vec<(ActorRef, ActorRef)>>>,
}

impl Actor for RaceProbe {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    self.asked.lock().push((context.self_ref(), context.sender()));
    Ok(())
  }
}

#[derive(Clone, Copy)]
enum InitialRoutees {
  Pool,
  Several,
  NoRoutee,
  /// A pool whose only routee and the asker live in another system, so the
  /// routee watches the reply address and the asker hears the ask across the
  /// gathering system's termination. The deadline rides on the routee's
  /// system, whose clock the trace moves (#705, #1452).
  Remote,
  /// A pool whose only routee lives in another system, which keeps the
  /// deadline, while the asker and the watcher live in the gathering system,
  /// so both outlive the routee's system (#1452).
  RemoteDeadline,
}

/// The second of the deadline of each ask, which starts at 10 and waits for 5.
/// The wheel keeps the deadline itself: it shows when the clock comes to it.
const DEADLINE: u64 = 15;

struct GatherFixture {
  layout: Layout,
  system: ActorSystem,
  /// The system of the routee, when it lives in another system.
  routee_system: Option<ActorSystem>,
  /// The tables of the system that keeps the ask's deadline: the routee's.
  shared: Arc<SharedTables>,
  clock: Arc<ManualClock>,
  /// The routee and the reply address it was asked from.
  ask: Option<(ActorRef, ActorRef)>,
  /// The two competing routees and their reply addresses in `MultiRoutee`.
  race_asks: Vec<(ActorRef, ActorRef)>,
  /// The timeout keys of the two competing routees in `MultiRoutee`.
  race_keys: Vec<ScatterGatherTimeoutKey>,
  /// The actor that watches the reply address, and whether it lives in the
  /// routee's system.
  watcher: Option<(ActorRef, bool)>,
  initial_key: Option<ScatterGatherTimeoutKey>,
  replies: Arc<Mutex<Vec<Message>>>,
  notices: Arc<Mutex<Vec<Terminated>>>,
  gather_dead_letters: Arc<Mutex<usize>>,
}

impl GatherFixture {
  fn start_race() -> Result<Self> {
    let clock = Arc::new(ManualClock(Mutex::new(Duration::from_secs(10))));
    let mut system = ActorSystem::with_setup(
      "TemporaryReplyRaceMBT",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())),
    );
    let shared = shared_of(&system)?;
    let gather_dead_letters = Arc::new(Mutex::new(0_usize));
    let dead_recorder = system.function_ref("gatherDeadReplies", {
      let gather_dead_letters = gather_dead_letters.clone();
      move |_, message: Message| {
        let reply = message.downcast_ref::<DeadLetter>().and_then(|letter| letter.message().downcast_ref::<&str>());
        if matches!(reply, Some(&"reply-1" | &"reply-2")) {
          *gather_dead_letters.lock() += 1;
        }
      }
    });
    if !system.event_stream().subscribe(Some(dead_recorder), EventClass::of::<DeadLetter>()) {
      return Err(IllegalStateException::new("the dead letter recorder did not subscribe".into()).into());
    }
    let replies: Arc<Mutex<Vec<Message>>> = Arc::default();
    let asked: Arc<Mutex<Vec<(ActorRef, ActorRef)>>> = Arc::default();
    let props = {
      let asked = asked.clone();
      Props::new(move || RaceProbe { asked: asked.clone() })
    };
    let within = Duration::from_secs(5);
    let pool =
      system.actor_of(props.with_router(RouterConfig::new(PoolKind::ScatterGatherFirstCompleted { within }, 2)));
    pool.tell("question", recorder(&mut system, &replies));
    system.run_until_idle();
    let mut race_asks = mem::take(&mut *asked.lock());
    race_asks.sort_by_key(|(_, replier)| {
      replier.path().name().strip_prefix("ask-$").and_then(|id| id.parse::<u64>().ok()).unwrap_or(0)
    });
    let race_keys: Vec<_> = shared.inner.with(|state| state.scheduled_router_deadlines.keys().copied().collect());
    if race_asks.len() != 2 || race_keys.len() != 2 {
      return Err(IllegalStateException::new("race did not start two routee asks and timers".into()).into());
    }
    Ok(Self {
      layout: Layout::MultiRoutee,
      system,
      routee_system: None,
      shared,
      clock,
      ask: None,
      race_asks,
      race_keys,
      watcher: None,
      initial_key: None,
      replies,
      notices: Arc::new(Mutex::new(Vec::new())),
      gather_dead_letters,
    })
  }

  fn start(initial_routees: InitialRoutees) -> Result<Self> {
    let clock = Arc::new(ManualClock(Mutex::new(Duration::from_secs(10))));
    let remote = matches!(initial_routees, InitialRoutees::Remote | InitialRoutees::RemoteDeadline);
    let clock_setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone()));
    let mut system = if remote {
      ActorSystem::new("TemporaryReplyGatherMBT", Arc::new(ChannelBoundary::new()))
    } else {
      ActorSystem::with_setup("TemporaryReplyGatherMBT", Arc::new(ChannelBoundary::new()), clock_setup.clone())
    };
    let mut routee_system = remote
      .then(|| ActorSystem::with_setup("TemporaryReplyGatherMBTRoutee", Arc::new(ChannelBoundary::new()), clock_setup));
    let shared = shared_of(routee_system.as_ref().unwrap_or(&system))?;
    let replies: Arc<Mutex<Vec<Message>>> = Arc::default();
    let asked: Arc<Mutex<Option<(ActorRef, ActorRef)>>> = Arc::default();
    let notices = Arc::new(Mutex::new(Vec::new()));
    let props = probe_props(&asked, &notices);
    let mut watcher = None;
    let within = Duration::from_secs(5);
    match (initial_routees, routee_system.as_mut()) {
      | (InitialRoutees::Remote | InitialRoutees::RemoteDeadline, Some(other)) => {
        let routee = other.actor_of(props);
        // With a remote deadline, the asker and the watcher stay in the
        // gathering system, so they outlive the routee's system. Otherwise
        // they live with the routee, so they outlive the gathering system.
        let sender = if matches!(initial_routees, InitialRoutees::RemoteDeadline) {
          watcher = Some((system.actor_of(probe_props(&Arc::default(), &notices)), false));
          recorder(&mut system, &replies)
        } else {
          recorder(other, &replies)
        };
        let pool = system
          .actor_of(Props::empty().with_router(RouterConfig::new(PoolKind::ScatterGatherFirstCompleted { within }, 0)));
        pool.tell(AddRoutee::new(Routee::ActorRef(routee)), sender.clone());
        system.run_until_idle();
        pool.tell("question", sender);
      },
      | (InitialRoutees::Pool, _) => {
        let pool =
          system.actor_of(props.with_router(RouterConfig::new(PoolKind::ScatterGatherFirstCompleted { within }, 1)));
        pool.tell("question", recorder(&mut system, &replies));
      },
      | (InitialRoutees::Several | InitialRoutees::NoRoutee, _) => {
        let routee = if matches!(initial_routees, InitialRoutees::Several) {
          Routee::Several(vec![Routee::ActorRef(system.actor_of(props))])
        } else {
          Routee::NoRoutee
        };
        let router = Router::new(Arc::new(ScatterGatherFirstCompletedRoutingLogic::new(within)), vec![routee]);
        router.route(Message::new("question"), recorder(&mut system, &replies), &system.dead_letters());
      },
      | (_, None) => return Err(IllegalStateException::new("routee system is missing".into()).into()),
    }
    system.run_until_idle();
    if let Some(other) = routee_system.as_mut() {
      other.run_until_idle();
      system.run_until_idle();
    }
    let ask = asked.lock().take();
    let initial_key = timer(&shared)?;
    let asks_a_routee = !matches!(initial_routees, InitialRoutees::Several | InitialRoutees::NoRoutee);
    if asks_a_routee && (ask.is_none() || initial_key.is_none()) {
      return Err(IllegalStateException::new("gather did not start a routee ask and timer".into()).into());
    }
    let watcher = watcher.or_else(|| ask.as_ref().map(|(routee, _)| (routee.clone(), remote)));
    let layout = match initial_routees {
      | InitialRoutees::Remote => Layout::RemoteRoutee,
      | InitialRoutees::RemoteDeadline => Layout::RemoteDeadline,
      | InitialRoutees::Several | InitialRoutees::NoRoutee => Layout::Unqueryable,
      | InitialRoutees::Pool => Layout::Local,
    };
    Ok(Self {
      layout,
      system,
      routee_system,
      shared,
      clock,
      ask,
      race_asks: Vec::new(),
      race_keys: Vec::new(),
      watcher,
      initial_key,
      replies,
      notices,
      gather_dead_letters: Arc::new(Mutex::new(0)),
    })
  }

  fn race_ask(&self, routee: i64) -> Result<&(ActorRef, ActorRef)> {
    let index = match routee {
      | 1 => 0,
      | 2 => 1,
      | other => return Err(IllegalStateException::new(format!("unexpected race routee {other}")).into()),
    };
    self.race_asks.get(index).ok_or_else(|| IllegalStateException::new("race routee is missing".into()).into())
  }

  fn ask(&self) -> Result<&(ActorRef, ActorRef)> {
    self.ask.as_ref().ok_or_else(|| IllegalStateException::new("no routee was asked".into()).into())
  }

  fn command(&self, action: &str) -> Result {
    let replier = self.ask()?.1.clone();
    let (watcher, in_routee_system) =
      self.watcher.as_ref().ok_or_else(|| IllegalStateException::new("no watcher".into()))?;
    let command = match action {
      | "Watch" => ReplyCommand::Watch(replier),
      | "Unwatch" => ReplyCommand::Unwatch(replier),
      | _ => ReplyCommand::Stop(replier),
    };
    // The watcher may outlive the other system, so its own system supplies
    // the sender.
    let sender = match (self.routee_system.as_ref(), in_routee_system) {
      | (Some(other), true) => other.dead_letters(),
      | _ => self.system.dead_letters(),
    };
    watcher.tell(command, sender);
    Ok(())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Advance" => {
        *self.clock.0.lock() = Duration::from_secs(pick_i64(step, "reading")?.try_into()?);
      },
      | "Reply" => {
        let (routee, replier) = self.ask()?;
        replier.tell("reply", routee.clone());
      },
      | "ReplyFailure" => {
        let (routee, replier) = self.ask()?;
        replier.tell(Status::failure(IllegalStateException::new("reply failure".into())), routee.clone());
      },
      | "ReplyAt" => {
        let now = Duration::from_secs(pick_i64(step, "reading")?.try_into()?);
        let (routee, replier) = self.ask()?;
        routee.tell(ReplyAt { clock: self.clock.clone(), now }, replier.clone());
      },
      | "ReplyFrom" => {
        let routee_id = pick_i64(step, "routee")?;
        let (routee, replier) = self.race_ask(routee_id)?;
        let payload = if routee_id == 1 { "reply-1" } else { "reply-2" };
        replier.tell(payload, routee.clone());
      },
      | "StopRoutee" => {
        let routee_id = pick_i64(step, "routee")?;
        let replier = self.race_ask(routee_id)?.1.clone();
        self.system.stop(&replier);
      },
      | action @ ("Watch" | "Unwatch" | "StopFromContext") => self.command(action)?,
      | "Terminate" => drop(self.system.terminate()),
      | "TerminateDeadlineSystem" => match self.routee_system.as_mut() {
        | Some(other) => drop(other.terminate()),
        | None => drop(self.system.terminate()),
      },
      | "StopFromSystem" => {
        let replier = self.ask()?.1.clone();
        self.system.stop(&replier);
      },
      | other => return Err(IllegalStateException::new(format!("unexpected scatter-gather action {other}")).into()),
    }
    for system in iter::once(&mut self.system).chain(self.routee_system.as_mut()) {
      if !system.is_terminated() {
        system.run_until_idle();
      }
    }
    // What the routee's system sent the gathering system, such as the
    // outcome for an asker there, arrives in this second run.
    if !self.system.is_terminated() {
      self.system.run_until_idle();
    }
    Ok(())
  }

  fn outcome(replies: &[Message]) -> Result<(Outcome, u64)> {
    Ok(match replies {
      | [] => (Outcome::Pending, 0),
      | [message] if message.downcast_ref::<&str>() == Some(&"reply") => (Outcome::Replied, 0),
      | [message] if message.downcast_ref::<&str>() == Some(&"reply-1") => (Outcome::Replied, 1),
      | [message] if message.downcast_ref::<&str>() == Some(&"reply-2") => (Outcome::Replied, 2),
      | [message] if cause_of(message).is_some_and(is_reply_failure) => (Outcome::Failed, 0),
      | [message] if cause_of(message).is_some_and(|cause| cause.is::<AskTimeoutException>()) => (Outcome::TimedOut, 0),
      | [message]
        if cause_of(message).is_some_and(|cause| {
          cause.downcast_ref::<TimeoutException>().is_some_and(|cause| cause.message() == "Timeout due to no routees")
        }) =>
      {
        (Outcome::NoRoutees, 0)
      },
      | [message] if cause_of(message).is_some_and(is_stopped) => (Outcome::Stopped, 0),
      | _ => return Err(IllegalStateException::new(format!("unexpected gather results: {replies:?}")).into()),
    })
  }

  fn race_state(&self) -> Result<ReplyState> {
    let (routee1_pending, routee2_pending) = self.shared.inner.with(|state| {
      let is_pending = |key| state.scheduled_router_deadlines.contains_key(key);
      (is_pending(&self.race_keys[0]), is_pending(&self.race_keys[1]))
    });
    let deadline = if routee1_pending || routee2_pending { DEADLINE } else { 0 };
    let timer_key = u64::from(routee1_pending) + u64::from(routee2_pending);
    let replies = self.replies.lock();
    let (outcome, winner) = Self::outcome(&replies)?;
    Ok(ReplyState {
      kind: Kind::Gather,
      layout: Layout::MultiRoutee,
      now: self.shared.now_opt().ok_or_else(|| IllegalStateException::new("clock is missing".into()))?.as_secs(),
      deadline,
      timer_key,
      outcome,
      replies: replies.len(),
      watching: false,
      notices: 0,
      system_terminated: self.system.is_terminated(),
      deadline_system_terminated: self.system.is_terminated(),
      ask_dead_letters: 0,
      routee1_pending,
      routee2_pending,
      winner,
      gather_dead_letters: *self.gather_dead_letters.lock(),
    })
  }

  fn state(&self) -> Result<ReplyState> {
    if self.layout == Layout::MultiRoutee {
      return self.race_state();
    }
    let (deadline, timer_key) = match timer(&self.shared)? {
      | Some(key) if Some(key) == self.initial_key => (DEADLINE, 1),
      | Some(key) => {
        return Err(
          IllegalStateException::new(format!("cancel key changed from {:?} to {key:?}", self.initial_key)).into(),
        );
      },
      | None => (0, 0),
    };
    let replies = self.replies.lock();
    let (outcome, winner) = Self::outcome(&replies)?;
    let notices = checked_notices(&self.notices, self.ask.as_ref().map(|(_, replier)| replier))?;
    let watching = match (self.watcher.as_ref(), self.ask.as_ref()) {
      | (Some((watcher, _)), Some((_, replier))) => self.shared.is_watching(watcher, replier),
      | _ => false,
    };
    let (system_terminated, deadline_system_terminated) = match self.routee_system.as_ref() {
      | Some(other) => (self.system.is_terminated(), other.is_terminated()),
      | None => (self.system.is_terminated(), self.system.is_terminated()),
    };
    Ok(ReplyState {
      kind: Kind::Gather,
      layout: self.layout,
      now: self.shared.now_opt().ok_or_else(|| IllegalStateException::new("clock is missing".into()))?.as_secs(),
      deadline,
      timer_key,
      outcome,
      replies: replies.len(),
      watching,
      notices,
      system_terminated,
      deadline_system_terminated,
      ask_dead_letters: 0,
      routee1_pending: false,
      routee2_pending: false,
      winner,
      gather_dead_letters: 0,
    })
  }
}

/// The failure an asker got, when it got one.
fn cause_of(message: &Message) -> Option<&(dyn error::Error + Send + Sync + 'static)> {
  message.downcast_ref::<Status>().and_then(Status::cause)
}

fn timer(shared: &SharedTables) -> Result<Option<ScatterGatherTimeoutKey>> {
  let (count, entry) = shared
    .inner
    .with(|state| (state.scheduled_router_deadlines.len(), state.scheduled_router_deadlines.keys().next().copied()));
  if count > 1 {
    return Err(IllegalStateException::new(format!("one ask has {count} pending timers")).into());
  }
  Ok(entry)
}

enum Fixture {
  Ask(Box<AskFixture>),
  Gather(Box<GatherFixture>),
}

#[derive(Default)]
struct ReplyDriver(Option<Fixture>);

impl ReplayDriver for ReplyDriver {
  type State = ReplyState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let routees = match step.action_taken() {
      | "StartAsk" => {
        self.0 = Some(Fixture::Ask(Box::new(AskFixture::start()?)));
        return Ok(());
      },
      | "Start" => InitialRoutees::Pool,
      | "StartSeveral" => InitialRoutees::Several,
      | "StartNoRoutee" => InitialRoutees::NoRoutee,
      | "StartRemoteRoutee" => InitialRoutees::Remote,
      | "StartRemoteDeadline" => InitialRoutees::RemoteDeadline,
      | "StartRace" => {
        self.0 = Some(Fixture::Gather(Box::new(GatherFixture::start_race()?)));
        return Ok(());
      },
      | _ => {
        return match self.0.as_mut() {
          | Some(Fixture::Ask(fixture)) => fixture.step(step.action_taken()),
          | Some(Fixture::Gather(fixture)) => fixture.step(step),
          | None => Err(IllegalStateException::new("trace has not started".into()).into()),
        };
      },
    };
    self.0 = Some(Fixture::Gather(Box::new(GatherFixture::start(routees)?)));
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ReplyDriver {
  type State = ReplyState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<ReplyDriver> for ReplyState {
  fn from_driver(driver: &ReplyDriver) -> Result<Self> {
    match driver.0.as_ref() {
      | Some(Fixture::Ask(fixture)) => fixture.state(),
      | Some(Fixture::Gather(fixture)) => fixture.state(),
      | None => Err(IllegalStateException::new("trace has not started".into()).into()),
    }
  }
}

const SPEC: &str = "../../crates/actor/kernel/specs/interface/temporary_reply_contract.qnt";
const SEED: &str = "0x269671";

type Mutant = RunMutant<'static, ReplyState>;

fn replay(tests: &[&str]) {
  for test in tests {
    let config = TestRunner {
      test_name: test.to_string(),
      gen_config: TestConfig {
        spec: SPEC.to_string(),
        main: None,
        test: test.to_string(),
        max_samples: Some(1),
        seed: SEED.to_string(),
      },
    };
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, ReplyDriver::default())
    } else {
      run_test(ReplyDriver::default(), config)
    };
    if let Err(error) = replay_result {
      panic!("{test}: {error:#}");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stopping_an_ask_reply_address_mbt() {
  replay(&[
    "askStopFromSystemTest",
    "askStopFromContextTest",
    "askStopAfterReplyTest",
    "askReplyAfterReplyTest",
    "askUnwatchBeforeStopTest",
    "askReplyFailureTest",
    "askReplyFailureAfterReplyTest",
  ]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn no_routee_mbt() {
  replay(&["onlyNoRouteeTest", "onlySeveralRouteesTest"]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn reply_death_watch_mbt() {
  replay(&[
    "watchReplyTest",
    "watchTimeoutTest",
    "replyAtDeadlineTest",
    "unwatchBeforeTimeoutTest",
    "unwatchBeforeReplyTest",
    "gatherReplyFailureTest",
  ]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn terminating_a_system_leaves_the_reply_address_mbt() {
  replay(&[
    "terminateLeavesDeadlineTest",
    "terminateThenReplyTest",
    "terminateAfterReplyTest",
    "deadlineSystemEndsPendingTest",
    "deadlineSystemAfterExpiryTest",
  ]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stopping_the_reply_address_fails_the_ask_mbt() {
  replay(&["stopFromSystemTest", "stopFromContextTest", "stopReplyWithoutWatcherTest", "stopReplyAfterTimeoutTest"]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn scatter_gather_first_completed_race_mbt() {
  replay(&[
    "raceSecondRouteeWinsTest",
    "raceFirstRouteeWinsLoserExpiresTest",
    "raceBothExpireTest",
    "raceStopFirstRouteeBlocksSecondTest",
  ]);
}

// Negative controls (#739, #853): each mutant breaks one rule of the model,
// and the real reply address rejects the run it changes, at the first state
// that differs and on what the rule decides (#969, #979). The mutant's runs
// keep their steps without their expectations.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn temporary_reply_rejects_each_mutant() {
  assert_rejects_run_mutants(SPEC, SEED, &mutants(), ReplyDriver::default);
}

fn mutants() -> [Mutant; 24] {
  [
    // Watching an address that has ended gives no notice.
    Mutant {
      name: "watch-after-end-silent",
      from: "else { ...s, notices: s.notices + 1 }",
      to: "else s",
      run: "watchReplyTest",
      at: "Watch",
      differs: |model, rust| model.notices != rust.notices,
    },
    // The ask's watcher hears nothing after the ask ended.
    Mutant {
      name: "ask-watch-after-end-silent",
      from: "else { ...s, notices: s.notices + 1 }",
      to: "else s",
      run: "askStopFromContextTest",
      at: "Watch",
      differs: |model, rust| model.notices != rust.notices,
    },
    // A stop leaves a pending address as it is.
    Mutant {
      name: "stop-keeps-pending",
      from: "if (r.outcome == Pending) complete(r, Stopped) else r",
      to: "r",
      run: "stopFromSystemTest",
      at: "StopFromSystem",
      differs: |model, rust| model.outcome != rust.outcome,
    },
    // A stop from the system leaves the ask pending.
    Mutant {
      name: "system-stop-keeps-pending",
      from: "transition(stop(s), StopFromSystem)",
      to: "transition(s, StopFromSystem)",
      run: "askStopFromSystemTest",
      at: "StopFromSystem",
      differs: |model, rust| model.outcome != rust.outcome,
    },
    // A stop from the actor's context does not reach the ask (#775).
    Mutant {
      name: "context-stop-keeps-pending",
      from: "transition(stop(s), StopFromContext)",
      to: "transition(s, StopFromContext)",
      run: "askStopFromContextTest",
      at: "StopFromContext",
      differs: |model, rust| model.outcome != rust.outcome,
    },
    // A stop ends the address without failing the ask (#772).
    Mutant {
      name: "stop-skips-asker-failure",
      from: "if (r.outcome == Pending) complete(r, Stopped) else r",
      to: "if (r.outcome == Pending) { ...complete(r, Stopped), replies: r.replies } else r",
      run: "stopFromContextTest",
      at: "StopFromContext",
      differs: |model, rust| model.replies != rust.replies,
    },
    // Every ending skips the watcher's notice (#705).
    Mutant {
      name: "end-skips-watcher-notice",
      from: "notices: r.notices + (if (r.watching) 1 else 0)",
      to: "notices: r.notices",
      run: "askStopFromSystemTest",
      at: "StopFromSystem",
      differs: |model, rust| model.notices != rust.notices,
    },
    // One entry alone, the stop from the actor's context, ends the address
    // without telling its watcher.
    Mutant {
      name: "context-stop-skips-watcher-notice",
      from: "transition(stop(s), StopFromContext)",
      to: "transition({ ...stop(s), notices: s.notices }, StopFromContext)",
      run: "stopFromContextTest",
      at: "StopFromContext",
      differs: |model, rust| model.notices != rust.notices,
    },
    // One entry alone, the reply, ends the address without telling its watcher.
    Mutant {
      name: "reply-skips-watcher-notice",
      from: "transition(if (s.outcome == Pending) complete(s, Replied) else lateReply(s), Reply)",
      to:
        "transition(if (s.outcome == Pending) { ...complete(s, Replied), notices: s.notices } else lateReply(s), Reply)",
      run: "watchReplyTest",
      at: "Reply",
      differs: |model, rust| model.notices != rust.notices,
    },
    // One entry alone, a normal ask reply, ends the address without telling its watcher (#130).
    Mutant {
      name: "ask-reply-skips-watcher-notice",
      from: "transition(if (s.outcome == Pending) complete(s, Replied) else lateReply(s), Reply)",
      to:
        "transition(if (s.outcome == Pending) { ...complete(s, Replied), notices: s.notices } else lateReply(s), Reply)",
      run: "askStopAfterReplyTest",
      at: "Reply",
      differs: |model, rust| model.notices != rust.notices,
    },
    // One entry alone, the expiry, ends the address without telling its watcher.
    Mutant {
      name: "expiry-skips-watcher-notice",
      from: "if (armed(s) and reading >= s.deadline) complete(moved, TimedOut) else moved",
      to: "if (armed(s) and reading >= s.deadline) { ...complete(moved, TimedOut), notices: s.notices } else moved",
      run: "watchTimeoutTest",
      at: "Advance",
      differs: |model, rust| model.notices != rust.notices,
    },
    // A reply that comes after the deadline loses, though the expiry has not run
    // (#2635).
    Mutant {
      name: "late-reply-loses",
      from: "transition(if (s.outcome == Pending) complete(moved, Replied) else moved",
      to:
        "transition(if (s.outcome == Pending) complete(moved, if (reading >= s.deadline) TimedOut else Replied) else moved",
      run: "replyAtDeadlineTest",
      at: "ReplyAt",
      differs: |model, rust| (&model.outcome, &rust.outcome) == (&Outcome::TimedOut, &Outcome::Replied),
    },
    // #705, the address before #1452: terminating the gathering system ends
    // the reply address that a routee in another system keeps.
    Mutant {
      name: "terminate-closes-address",
      from: "transition({ ...s, systemTerminated: true }, Terminate)",
      to: "transition({ ...stop(s), systemTerminated: true }, Terminate)",
      run: "terminateLeavesDeadlineTest",
      at: "Terminate",
      differs: |model, rust| model.outcome != rust.outcome,
    },
    // The deadline outlives the routee's system and expires the address (the
    // form before #1452).
    Mutant {
      name: "deadline-system-keeps-deadline",
      from: "val updated = if (armed(s)) { ...s, deadline: 0, timerKey: 0 } else s",
      to: "val updated = s",
      run: "deadlineSystemEndsPendingTest",
      at: "TerminateDeadlineSystem",
      differs: |model, rust| model.timer_key != rust.timer_key,
    },
    // A reply to the address of an ask that has ended is dropped, not sent to
    // dead letters (#2030).
    Mutant {
      name: "ask-late-reply-dropped",
      from: "else lateReply(s), Reply)",
      to: "else s, Reply)",
      run: "askReplyAfterReplyTest",
      at: "Reply",
      differs: |model, rust| model.ask_dead_letters != rust.ask_dead_letters,
    },
    // Unwatch keeps the watch.
    Mutant {
      name: "unwatch-keeps-watching",
      from: "transition({ ...s, watching: false }, Unwatch)",
      to: "transition(s, Unwatch)",
      run: "unwatchBeforeReplyTest",
      at: "Unwatch",
      differs: |model, rust| model.watching != rust.watching,
    },
    // A Status.Failure reply is recorded as a normal reply (#1907).
    Mutant {
      name: "failure-reply-as-replied",
      from: "if (s.outcome == Pending) complete(s, Failed) else lateReply(s), ReplyFailure",
      to: "if (s.outcome == Pending) complete(s, Replied) else lateReply(s), ReplyFailure",
      run: "askReplyFailureTest",
      at: "ReplyFailure",
      differs: |model, rust| model.outcome != rust.outcome,
    },
    // A Status.Failure to the address of an ask that has ended is dropped, not
    // sent to dead letters (#1907, #2030).
    Mutant {
      name: "ask-late-failure-dropped",
      from: "if (s.outcome == Pending) complete(s, Failed) else lateReply(s), ReplyFailure",
      to: "if (s.outcome == Pending) complete(s, Failed) else s, ReplyFailure",
      run: "askReplyFailureAfterReplyTest",
      at: "ReplyFailure",
      differs: |model, rust| model.ask_dead_letters != rust.ask_dead_letters,
    },
    // Multi-routee race: a losing routee overwrites the first winner (#1894).
    Mutant {
      name: "race-loser-overwrites-winner",
      from: "      } else cleared\n    } else {",
      to: "      } else { ...cleared, winner: routee }\n    } else {",
      run: "raceSecondRouteeWinsTest",
      at: "ReplyFrom",
      differs: |model, rust| model.winner != rust.winner,
    },
    // Multi-routee race: a losing routee delivers a second reply (#1894).
    Mutant {
      name: "race-loser-double-completes",
      from: "      } else cleared\n    } else {",
      to: "      } else { ...cleared, replies: r.replies + 1 }\n    } else {",
      run: "raceSecondRouteeWinsTest",
      at: "ReplyFrom",
      differs: |model, rust| model.replies != rust.replies,
    },
    // Multi-routee race: a duplicate reply to an ended routee is dropped instead of dead-lettered (#1894).
    Mutant {
      name: "race-duplicate-reply-dropped",
      from: "gatherDeadLetters: r.gatherDeadLetters + 1,",
      to: "gatherDeadLetters: r.gatherDeadLetters,",
      run: "raceSecondRouteeWinsTest",
      at: "ReplyFrom",
      differs: |model, rust| model.gather_dead_letters != rust.gather_dead_letters,
    },
    // A non-empty gather with only NoRoutee fails early instead of staying pending (#131).
    Mutant {
      name: "no-routee-fails-early",
      from: "layout: Unqueryable, deadline: 0, timerKey: 0, outcome: Pending, replies: 0",
      to: "layout: Unqueryable, deadline: 0, timerKey: 0, outcome: NoRoutees, replies: 1",
      run: "onlyNoRouteeTest",
      at: "StartNoRoutee",
      differs: |model, rust| model.outcome != rust.outcome || model.replies != rust.replies,
    },
    // A non-empty gather with only Several fails early instead of staying pending (#131).
    Mutant {
      name: "several-routees-fail-early",
      from: "layout: Unqueryable, deadline: 0, timerKey: 0, outcome: Pending, replies: 0",
      to: "layout: Unqueryable, deadline: 0, timerKey: 0, outcome: NoRoutees, replies: 1",
      run: "onlySeveralRouteesTest",
      at: "StartSeveral",
      differs: |model, rust| model.outcome != rust.outcome || model.replies != rust.replies,
    },
    // A gather whose routees cannot be asked still schedules its deadline.
    Mutant {
      name: "several-routees-keep-deadline",
      from: "layout: Unqueryable, deadline: 0, timerKey: 0,",
      to: "layout: Unqueryable,",
      run: "onlySeveralRouteesTest",
      at: "StartSeveral",
      differs: |model, rust| (model.deadline, model.timer_key) != (rust.deadline, rust.timer_key),
    },
  ]
}
