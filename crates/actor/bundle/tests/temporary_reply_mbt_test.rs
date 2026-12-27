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

//! Replays `../kernel/specs/interface/temporary_reply_contract.qnt` through the
//! reply addresses of asks and of scatter-gather routers, with public API alone.
//!
//! The fields of the model's `Observation` are read from the system. What the
//! model remembers beside them, such as a deadline or a watch, shows in one of
//! them in a later step: a deadline that is gone gives no outcome, and a watch
//! that is gone gives no notice.

mod support {
  #[expect(dead_code, reason = "this replay plays the runs of the spec and takes no random walks")]
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::error::Error;
use std::path::PathBuf;
use std::rc::Rc;
use std::result::Result as StdResult;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::{env, fs, iter, mem, process};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::error::{ActorKilledError, IllegalStateException};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Status, Terminated};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::{AskError, AskFuture};
use fraktor_actor_kernel::kernel::routing::management::AddRoutee;
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
use fraktor_actor_kernel::kernel::routing::scatter_gather::ScatterGatherFirstCompletedRoutingLogic;
use fraktor_actor_kernel::kernel::routing::{AskTimeoutException, Routee, Router, TimeoutException};
use fraktor_actor_port::Clock;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config as TestRunner, TestConfig};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

struct ManualClock(Mutex<Duration>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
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
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> StdResult<(), ActorError> {
    if let Some(reply) = message.downcast_ref::<ReplyAt>() {
      *reply.clock.0.lock().unwrap() = reply.now;
      context.sender().tell("reply", context.self_ref());
    } else if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.notices.lock().unwrap().push(notice.clone());
    } else if let Some(command) = message.downcast_ref::<ReplyCommand>() {
      match command {
        | ReplyCommand::Watch(target) => drop(context.watch(target)?),
        | ReplyCommand::Unwatch(target) => drop(context.unwatch(target)),
        | ReplyCommand::Stop(target) => context.stop(target),
      }
    } else {
      *self.asked.lock().unwrap() = Some((context.self_ref(), context.sender()));
    };
    Ok(())
  }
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

/// What a user sees of a reply address, as the model's `Observation` names it.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  outcome: Outcome,
  replies: usize,
  notices: usize,
  ask_dead_letters: usize,
  gather_dead_letters: usize,
  winner: u64,
  system_terminated: bool,
  deadline_system_terminated: bool,
}

impl Fields for Observation {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("outcome", format!("{:?}", self.outcome)),
      ("replies", self.replies.to_string()),
      ("notices", self.notices.to_string()),
      ("askDeadLetters", self.ask_dead_letters.to_string()),
      ("gatherDeadLetters", self.gather_dead_letters.to_string()),
      ("winner", self.winner.to_string()),
      ("systemTerminated", self.system_terminated.to_string()),
      ("deadlineSystemTerminated", self.deadline_system_terminated.to_string()),
    ]
  }
}

fn pick_i64(step: &dyn StepView, name: &str) -> Result<i64> {
  let pick = step.nondet_pick(name).ok_or_else(|| IllegalStateException::new(format!("missing pick {name}")))?;
  Ok(i64::deserialize(pick.clone())?)
}

fn is_stopped(cause: &(dyn Error + Send + Sync + 'static)) -> bool {
  cause.downcast_ref::<ActorKilledError>().is_some_and(|stopped| stopped.message() == "Stopped")
}

fn is_reply_failure(cause: &(dyn Error + Send + Sync + 'static)) -> bool {
  cause.downcast_ref::<IllegalStateException>().is_some_and(|failure| failure.to_string() == "reply failure")
}

fn probe_props(asked: &Arc<Mutex<Option<(ActorRef, ActorRef)>>>, notices: &Arc<Mutex<Vec<Terminated>>>) -> Props {
  let asked = asked.clone();
  let notices = notices.clone();
  Props::new(move || Probe { asked: asked.clone(), notices: notices.clone() })
}

fn recorder(system: &mut ActorSystem, replies: &Arc<Mutex<Vec<Message>>>) -> ActorRef {
  let replies = replies.clone();
  system.function_ref("replies", move |_: Option<&ActorRef>, message: Message| replies.lock().unwrap().push(message))
}

/// An ask without a deadline to a probe, piped to a recorder. The probe
/// watches the reply address.
struct AskFixture {
  system: ActorSystem,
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
    let dead_replies = Arc::new(Mutex::new(0_usize));
    let dead_recorder = system.function_ref("deadReplies", {
      let dead_replies = dead_replies.clone();
      move |_, message: Message| {
        let is_dead_reply = message.downcast_ref::<DeadLetter>().is_some_and(|letter| {
          letter.message().downcast_ref::<&str>() == Some(&"reply")
            || cause_of(letter.message()).is_some_and(is_reply_failure)
        });
        if is_dead_reply {
          *dead_replies.lock().unwrap() += 1;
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
      .unwrap()
      .take()
      .map(|(_, replier)| replier)
      .ok_or_else(|| IllegalStateException::new("ask was not delivered".into()))?;
    Ok(Self { system, responder, replier, future, replies, notices, dead_replies })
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

  fn state(&self) -> Result<Observation> {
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
    let replies = self.replies.lock().unwrap();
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
    Ok(Observation {
      outcome,
      replies: replies.len(),
      notices,
      ask_dead_letters: *self.dead_replies.lock().unwrap(),
      gather_dead_letters: 0,
      winner: 0,
      system_terminated: false,
      deadline_system_terminated: false,
    })
  }
}

/// The notices of `notices`, each of which must tell of `replier`.
fn checked_notices(notices: &Mutex<Vec<Terminated>>, replier: Option<&ActorRef>) -> Result<usize> {
  let notices = notices.lock().unwrap();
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
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> StdResult<(), ActorError> {
    self.asked.lock().unwrap().push((context.self_ref(), context.sender()));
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

struct GatherFixture {
  system: ActorSystem,
  /// The system of the routee, when it lives in another system.
  routee_system: Option<ActorSystem>,
  clock: Arc<ManualClock>,
  /// The routee and the reply address it was asked from.
  ask: Option<(ActorRef, ActorRef)>,
  /// The two competing routees and their reply addresses in `MultiRoutee`.
  race_asks: Vec<(ActorRef, ActorRef)>,
  /// The actor that watches the reply address, and whether it lives in the
  /// routee's system.
  watcher: Option<(ActorRef, bool)>,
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
    let gather_dead_letters = Arc::new(Mutex::new(0_usize));
    let dead_recorder = system.function_ref("gatherDeadReplies", {
      let gather_dead_letters = gather_dead_letters.clone();
      move |_, message: Message| {
        let reply = message.downcast_ref::<DeadLetter>().and_then(|letter| letter.message().downcast_ref::<&str>());
        if matches!(reply, Some(&"reply-1" | &"reply-2")) {
          *gather_dead_letters.lock().unwrap() += 1;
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
    let mut race_asks = mem::take(&mut *asked.lock().unwrap());
    race_asks.sort_by_key(|(_, replier)| {
      replier.path().name().strip_prefix("ask-$").and_then(|id| id.parse::<u64>().ok()).unwrap_or(0)
    });
    if race_asks.len() != 2 {
      return Err(IllegalStateException::new("race did not start two routee asks".into()).into());
    }
    Ok(Self {
      system,
      routee_system: None,
      clock,
      ask: None,
      race_asks,
      watcher: None,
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
    let ask = asked.lock().unwrap().take();
    let asks_a_routee = !matches!(initial_routees, InitialRoutees::Several | InitialRoutees::NoRoutee);
    if asks_a_routee && ask.is_none() {
      return Err(IllegalStateException::new("gather did not start a routee ask".into()).into());
    }
    let watcher = watcher.or_else(|| ask.as_ref().map(|(routee, _)| (routee.clone(), remote)));
    Ok(Self {
      system,
      routee_system,
      clock,
      ask,
      race_asks: Vec::new(),
      watcher,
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
        *self.clock.0.lock().unwrap() = Duration::from_secs(pick_i64(step, "reading")?.try_into()?);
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

  fn state(&self) -> Result<Observation> {
    let replies = self.replies.lock().unwrap();
    let (outcome, winner) = Self::outcome(&replies)?;
    let notices = checked_notices(&self.notices, self.ask.as_ref().map(|(_, replier)| replier))?;
    let deadline_system = self.routee_system.as_ref().unwrap_or(&self.system);
    Ok(Observation {
      outcome,
      replies: replies.len(),
      notices,
      ask_dead_letters: 0,
      gather_dead_letters: *self.gather_dead_letters.lock().unwrap(),
      winner,
      system_terminated: self.system.is_terminated(),
      deadline_system_terminated: deadline_system.is_terminated(),
    })
  }
}

/// The failure an asker got, when it got one.
fn cause_of(message: &Message) -> Option<&(dyn Error + Send + Sync + 'static)> {
  message.downcast_ref::<Status>().and_then(Status::cause)
}

enum Fixture {
  Ask(Box<AskFixture>),
  Gather(Box<GatherFixture>),
}

struct ReplyDriver {
  trail: Rc<RefCell<Trail>>,
  fixture: Option<Fixture>,
}

impl ReplyDriver {
  fn new(trail: &Rc<RefCell<Trail>>) -> Self {
    Self { trail: Rc::clone(trail), fixture: None }
  }
}

impl ReplayDriver for ReplyDriver {
  type State = Compared<Observation>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if !self.trail.borrow_mut().begin(step.action_taken()) {
      return Ok(());
    }
    let routees = match step.action_taken() {
      | "StartAsk" => {
        self.fixture = Some(Fixture::Ask(Box::new(AskFixture::start()?)));
        return Ok(());
      },
      | "Start" => InitialRoutees::Pool,
      | "StartSeveral" => InitialRoutees::Several,
      | "StartNoRoutee" => InitialRoutees::NoRoutee,
      | "StartRemoteRoutee" => InitialRoutees::Remote,
      | "StartRemoteDeadline" => InitialRoutees::RemoteDeadline,
      | "StartRace" => {
        self.fixture = Some(Fixture::Gather(Box::new(GatherFixture::start_race()?)));
        return Ok(());
      },
      | _ => {
        return match self.fixture.as_mut() {
          | Some(Fixture::Ask(fixture)) => fixture.step(step.action_taken()),
          | Some(Fixture::Gather(fixture)) => fixture.step(step),
          | None => Err(IllegalStateException::new("trace has not started".into()).into()),
        };
      },
    };
    self.fixture = Some(Fixture::Gather(Box::new(GatherFixture::start(routees)?)));
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ReplyDriver {
  type State = Compared<Observation>;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<ReplyDriver> for Compared<Observation> {
  fn from_driver(driver: &ReplyDriver) -> Result<Self> {
    let state = match driver.fixture.as_ref() {
      | Some(Fixture::Ask(fixture)) => fixture.state()?,
      | Some(Fixture::Gather(fixture)) => fixture.state()?,
      | None => return Err(IllegalStateException::new("trace has not started".into()).into()),
    };
    Ok(Self::observed(state, &driver.trail))
  }
}

const SPEC: &str = "../kernel/specs/interface/temporary_reply_contract.qnt";
const SEED: &str = "0x269671";

/// Replays the run `test` of the spec, or of a broken copy of it, and returns where
/// the system first leaves it.
fn replay_run(broken: Option<&BrokenSpec>, test: &str, name: String) -> Differences {
  let config = TestRunner {
    test_name: name.clone(),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: Some("temporary_reply".to_string()),
      test: test.to_string(),
      max_samples: Some(1),
      seed: SEED.to_string(),
    },
  };
  let trail = Rc::default();
  let driver = ReplyDriver::new(&trail);
  let result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    let config = match broken {
      | Some(broken) => broken.in_place_of_the_spec(config),
      | None => config,
    };
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else if let Some(broken) = broken {
    run_test(driver, broken.in_place_of_the_spec(config))
  } else {
    run_test(driver, config)
  };
  result.unwrap_or_else(|error| panic!("{name}: {error:#}"));
  let (steps, differences) = trail.borrow().outcome();
  assert!(steps > 1, "{name}: the run takes steps");
  differences
}

fn replay(tests: &[&str]) {
  for test in tests {
    assert_eq!(replay_run(None, test, test.to_string()), Differences::new(), "{test}: the system follows the model");
  }
}

/// A copy of the spec that is removed on drop. It keeps the file name, which
/// names the spec in the ITF cache and in the trace evidence.
struct BrokenSpec {
  directory: PathBuf,
  path: String,
}

impl BrokenSpec {
  fn new(name: &str, source: &str) -> Self {
    let directory = env::temp_dir().join(format!("fraktor-temporary-reply-{name}-{}", process::id()));
    fs::create_dir(&directory).expect("create a directory for the broken spec");
    let path = directory.join("temporary_reply_contract.qnt");
    fs::write(&path, source).expect("write the broken spec");
    Self { path: path.to_str().expect("a UTF-8 temporary path").to_string(), directory }
  }

  fn in_place_of_the_spec(&self, mut config: TestRunner<TestConfig>) -> TestRunner<TestConfig> {
    config.gen_config.spec.clone_from(&self.path);
    config
  }
}

impl Drop for BrokenSpec {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.directory));
  }
}

/// `source` without the lines and line ends that expect something of a run. A
/// mutant breaks what the runs expect, and `quint test` writes no trace for a
/// run that fails.
fn without_expects(source: &str) -> String {
  let kept = |line: &str| line.find(".expect(").unwrap_or(line.len());
  source.lines().map(|line| format!("{}\n", &line[..kept(line)])).collect()
}

/// One broken rule of the model. The system leaves its run after `at`, in the
/// fields of `found`: the name, the value in the model and the one in the system.
struct Mutant {
  name: &'static str,
  from: &'static str,
  to: &'static str,
  run: &'static str,
  at: &'static str,
  found: &'static [(&'static str, &'static str, &'static str)],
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
// that differs and on the values that the rule decides (#969, #979).
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn temporary_reply_rejects_each_mutant() {
  let source = fs::read_to_string(SPEC).expect("read the spec");
  for Mutant { name, from, to, run, at, found } in mutants() {
    assert_eq!(source.matches(from).count(), 1, "the {name} mutation names one place in the spec");
    let spec = BrokenSpec::new(name, &without_expects(&source.replacen(from, to, 1)));
    let differences = replay_run(Some(&spec), run, format!("{run} {name}"));
    assert_eq!(differences, differences_after(at, found), "{name}: {run} differs after `{at}`");
  }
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
      found: &[("notices", "1", "2")],
    },
    // The ask's watcher hears nothing after the ask ended.
    Mutant {
      name: "ask-watch-after-end-silent",
      from: "else { ...s, notices: s.notices + 1 }",
      to: "else s",
      run: "askStopFromContextTest",
      at: "Watch",
      found: &[("notices", "1", "2")],
    },
    // A stop leaves a pending address as it is.
    Mutant {
      name: "stop-keeps-pending",
      from: "if (r.outcome == Pending) complete(r, Stopped) else r",
      to: "r",
      run: "stopFromSystemTest",
      at: "StopFromSystem",
      found: &[("outcome", "Pending", "Stopped"), ("replies", "0", "1"), ("notices", "0", "1")],
    },
    // A stop from the system leaves the ask pending.
    Mutant {
      name: "system-stop-keeps-pending",
      from: "transition(stop(s), StopFromSystem)",
      to: "transition(s, StopFromSystem)",
      run: "askStopFromSystemTest",
      at: "StopFromSystem",
      found: &[("outcome", "Pending", "Stopped"), ("replies", "0", "1"), ("notices", "0", "1")],
    },
    // A stop from the actor's context does not reach the ask (#775).
    Mutant {
      name: "context-stop-keeps-pending",
      from: "transition(stop(s), StopFromContext)",
      to: "transition(s, StopFromContext)",
      run: "askStopFromContextTest",
      at: "StopFromContext",
      found: &[("outcome", "Pending", "Stopped"), ("replies", "0", "1"), ("notices", "0", "1")],
    },
    // A stop ends the address without failing the ask (#772).
    Mutant {
      name: "stop-skips-asker-failure",
      from: "if (r.outcome == Pending) complete(r, Stopped) else r",
      to: "if (r.outcome == Pending) { ...complete(r, Stopped), replies: r.replies } else r",
      run: "stopFromContextTest",
      at: "StopFromContext",
      found: &[("replies", "0", "1")],
    },
    // Every ending skips the watcher's notice (#705).
    Mutant {
      name: "end-skips-watcher-notice",
      from: "notices: r.notices + (if (r.watching) 1 else 0)",
      to: "notices: r.notices",
      run: "askStopFromSystemTest",
      at: "StopFromSystem",
      found: &[("notices", "0", "1")],
    },
    // One entry alone, the stop from the actor's context, ends the address
    // without telling its watcher.
    Mutant {
      name: "context-stop-skips-watcher-notice",
      from: "transition(stop(s), StopFromContext)",
      to: "transition({ ...stop(s), notices: s.notices }, StopFromContext)",
      run: "stopFromContextTest",
      at: "StopFromContext",
      found: &[("notices", "0", "1")],
    },
    // One entry alone, the reply, ends the address without telling its watcher.
    Mutant {
      name: "reply-skips-watcher-notice",
      from: "transition(if (s.outcome == Pending) complete(s, Replied) else lateReply(s), Reply)",
      to:
        "transition(if (s.outcome == Pending) { ...complete(s, Replied), notices: s.notices } else lateReply(s), Reply)",
      run: "watchReplyTest",
      at: "Reply",
      found: &[("notices", "0", "1")],
    },
    // One entry alone, a normal ask reply, ends the address without telling its watcher (#130).
    Mutant {
      name: "ask-reply-skips-watcher-notice",
      from: "transition(if (s.outcome == Pending) complete(s, Replied) else lateReply(s), Reply)",
      to:
        "transition(if (s.outcome == Pending) { ...complete(s, Replied), notices: s.notices } else lateReply(s), Reply)",
      run: "askStopAfterReplyTest",
      at: "Reply",
      found: &[("notices", "0", "1")],
    },
    // One entry alone, the expiry, ends the address without telling its watcher.
    Mutant {
      name: "expiry-skips-watcher-notice",
      from: "if (armed(s) and reading >= s.deadline) complete(moved, TimedOut) else moved",
      to: "if (armed(s) and reading >= s.deadline) { ...complete(moved, TimedOut), notices: s.notices } else moved",
      run: "watchTimeoutTest",
      at: "Advance",
      found: &[("notices", "0", "1")],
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
      found: &[("outcome", "TimedOut", "Replied")],
    },
    // #705, the address before #1452: terminating the gathering system ends
    // the reply address that a routee in another system keeps.
    Mutant {
      name: "terminate-closes-address",
      from: "transition({ ...s, systemTerminated: true }, Terminate)",
      to: "transition({ ...stop(s), systemTerminated: true }, Terminate)",
      run: "terminateLeavesDeadlineTest",
      at: "Terminate",
      found: &[("outcome", "Stopped", "Pending"), ("replies", "1", "0"), ("notices", "1", "0")],
    },
    // The deadline outlives the routee's system and expires the address (the
    // form before #1452).
    Mutant {
      name: "deadline-system-keeps-deadline",
      from: "val updated = if (armed(s)) { ...s, deadline: 0 } else s",
      to: "val updated = s",
      run: "deadlineSystemEndsPendingTest",
      at: "Advance",
      found: &[("outcome", "TimedOut", "Pending"), ("replies", "1", "0"), ("notices", "1", "0")],
    },
    // A reply to the address of an ask that has ended is dropped, not sent to
    // dead letters (#2030).
    Mutant {
      name: "ask-late-reply-dropped",
      from: "else lateReply(s), Reply)",
      to: "else s, Reply)",
      run: "askReplyAfterReplyTest",
      at: "Reply",
      found: &[("askDeadLetters", "0", "1")],
    },
    // Unwatch keeps the watch.
    Mutant {
      name: "unwatch-keeps-watching",
      from: "transition({ ...s, watching: false }, Unwatch)",
      to: "transition(s, Unwatch)",
      run: "unwatchBeforeReplyTest",
      at: "Reply",
      found: &[("notices", "1", "0")],
    },
    // A Status.Failure reply is recorded as a normal reply (#1907).
    Mutant {
      name: "failure-reply-as-replied",
      from: "if (s.outcome == Pending) complete(s, Failed) else lateReply(s), ReplyFailure",
      to: "if (s.outcome == Pending) complete(s, Replied) else lateReply(s), ReplyFailure",
      run: "askReplyFailureTest",
      at: "ReplyFailure",
      found: &[("outcome", "Replied", "Failed")],
    },
    // A Status.Failure to the address of an ask that has ended is dropped, not
    // sent to dead letters (#1907, #2030).
    Mutant {
      name: "ask-late-failure-dropped",
      from: "if (s.outcome == Pending) complete(s, Failed) else lateReply(s), ReplyFailure",
      to: "if (s.outcome == Pending) complete(s, Failed) else s, ReplyFailure",
      run: "askReplyFailureAfterReplyTest",
      at: "ReplyFailure",
      found: &[("askDeadLetters", "0", "1")],
    },
    // Multi-routee race: a losing routee overwrites the first winner (#1894).
    Mutant {
      name: "race-loser-overwrites-winner",
      from: "      } else cleared\n    } else {",
      to: "      } else { ...cleared, winner: routee }\n    } else {",
      run: "raceSecondRouteeWinsTest",
      at: "ReplyFrom",
      found: &[("winner", "1", "2")],
    },
    // Multi-routee race: a losing routee delivers a second reply (#1894).
    Mutant {
      name: "race-loser-double-completes",
      from: "      } else cleared\n    } else {",
      to: "      } else { ...cleared, replies: r.replies + 1 }\n    } else {",
      run: "raceSecondRouteeWinsTest",
      at: "ReplyFrom",
      found: &[("replies", "2", "1")],
    },
    // Multi-routee race: a duplicate reply to an ended routee is dropped instead of dead-lettered (#1894).
    Mutant {
      name: "race-duplicate-reply-dropped",
      from: "gatherDeadLetters: r.gatherDeadLetters + 1,",
      to: "gatherDeadLetters: r.gatherDeadLetters,",
      run: "raceSecondRouteeWinsTest",
      at: "ReplyFrom",
      found: &[("gatherDeadLetters", "0", "1")],
    },
    // A non-empty gather with only NoRoutee fails early instead of staying pending (#131).
    Mutant {
      name: "no-routee-fails-early",
      from: "layout: Unqueryable, deadline: 0, outcome: Pending, replies: 0",
      to: "layout: Unqueryable, deadline: 0, outcome: NoRoutees, replies: 1",
      run: "onlyNoRouteeTest",
      at: "StartNoRoutee",
      found: &[("outcome", "NoRoutees", "Pending"), ("replies", "1", "0")],
    },
    // A non-empty gather with only Several fails early instead of staying pending (#131).
    Mutant {
      name: "several-routees-fail-early",
      from: "layout: Unqueryable, deadline: 0, outcome: Pending, replies: 0",
      to: "layout: Unqueryable, deadline: 0, outcome: NoRoutees, replies: 1",
      run: "onlySeveralRouteesTest",
      at: "StartSeveral",
      found: &[("outcome", "NoRoutees", "Pending"), ("replies", "1", "0")],
    },
    // A gather whose routees cannot be asked still schedules its deadline.
    Mutant {
      name: "several-routees-keep-deadline",
      from: "layout: Unqueryable, deadline: 0,",
      to: "layout: Unqueryable,",
      run: "onlySeveralRouteesTest",
      at: "Advance",
      found: &[("outcome", "TimedOut", "Pending"), ("replies", "1", "0")],
    },
  ]
}
