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

//! Replays crates/actor/kernel/specs/interface/send_failure_contract.qnt on a real actor system
//! (#2568): each `sendFrom` sends a message from this thread or from an actor
//! to a receiver whose queue panics for some of them.

use std::{
  any::{Any, TypeId},
  collections::BTreeSet,
  io, marker,
  panic::{catch_unwind, AssertUnwindSafe},
  result, slice,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    dead_letter::DeadLetter,
    dispatch_settings::{DispatchSettings, MailboxDefinition, MailboxKind, MailboxSemantics},
    logging::{EventSink, LogEvent, LogLevel},
    setup::ActorSystemSetup,
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, PoisonPill, Props,
  },
  dispatch::message_queue::{ClassifiedEnvelope, MessagePriority, MessageQueue, MessageQueueFactory, PriorityQueue},
  event::EventClass,
  message::{Envelope, Message, MessageEnvelope},
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "../../actor/kernel/specs/interface/send_failure_contract.qnt";
const STEPS: usize = 10;
const MAILBOX: &str = "failing";
const REFUSED: MessagePriority = MessagePriority::new(1);

/// A message that says which send it was.
#[derive(Clone, Copy, Debug)]
struct Plain(i64);

/// A message for which the enqueue of the receiver's queue panics.
#[derive(Clone, Copy, Debug)]
struct NoPlace(i64);

/// A message that panics when it is asked for its type.
struct NoType;

impl MessageEnvelope for NoType {
  type Message = String;

  fn message_type_id(&self) -> TypeId {
    panic!("no message type")
  }
}

fn message(kind: &str, id: i64) -> io::Result<Message> {
  Ok(match kind {
    | "plain" => Message::new(Plain(id)),
    | "noPlace" => Message::new(NoPlace(id)),
    | "noType" => Message::from_envelope(NoType),
    | other => return Err(io::Error::other(format!("the driver does not know the kind `{other}`"))),
  })
}

/// A stable priority queue whose enqueue panics for [`NoPlace`], and whose
/// function asks each message for its type.
struct Failing(PriorityQueue);

impl MessageQueue for Failing {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    self.0.classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    assert!(envelope.priority() != REFUSED, "no place in the queue");
    self.0.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.0.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.0.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.0.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.0.drain()
  }
}

struct Factory;

impl MessageQueueFactory for Factory {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let rank = |message: &Message| {
      assert!(!message.is::<NoType>(), "no message type");
      if message.is::<NoPlace>() {
        REFUSED
      } else {
        MessagePriority::new(0)
      }
    };
    Arc::new(Failing(PriorityQueue::new(rank, true, locks)))
  }
}

/// The state of the spec that shows in the system.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpecState {
  stopped: bool,
  placed: Vec<i64>,
  taken: usize,
  reports: i64,
  sender_failures: i64,
}

impl From<SpecState> for Observed {
  fn from(mut spec: SpecState) -> Self {
    let rest = spec.placed.split_off(spec.taken);
    Self {
      handled: spec.placed,
      letters: if spec.stopped { rest } else { Vec::new() },
      reports: spec.reports,
      sender_failures: spec.sender_failures,
    }
  }
}

/// What the replay sees of the system.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", from = "SpecState")]
struct Observed {
  handled: Vec<i64>,
  letters: Vec<i64>,
  reports: i64,
  sender_failures: i64,
}

type Shared = Arc<Mutex<Observed>>;

fn with<R>(shared: &Shared, change: impl FnOnce(&mut Observed) -> R) -> R {
  change(&mut shared.lock().expect("no panic holds what was observed"))
}

struct Receiver(Shared);

impl Actor for Receiver {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(Plain(id)) = message.downcast_ref::<Plain>() {
      with(&self.0, |seen| seen.handled.push(*id));
    }
    Ok(())
  }
}

/// What the sender is asked to send.
#[derive(Clone)]
struct Send {
  kind: String,
  id: i64,
  to: ActorRef,
}

struct Sender(Shared);

impl Actor for Sender {
  fn post_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
  ) -> result::Result<(), ActorError> {
    with(&self.0, |seen| seen.sender_failures += 1);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, request: Message) -> result::Result<(), ActorError> {
    if let Some(Send { kind, id, to }) = request.downcast_ref::<Send>() {
      to.tell(message(kind, *id).expect("a kind of the spec"), context.self_ref());
    }
    Ok(())
  }
}

struct Letters(Shared);

impl Actor for Letters {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      let id = letter.message().downcast_ref::<Plain>().map(|Plain(id)| *id);
      let id = id.or_else(|| letter.message().downcast_ref::<NoPlace>().map(|NoPlace(id)| *id));
      with(&self.0, |seen| seen.letters.extend(id));
    }
    Ok(())
  }
}

/// Counts the errors that name the receiver and have the text of a failed send.
struct Reports(Shared);

impl EventSink for Reports {
  fn publish(&self, event: &dyn LogEvent) {
    let of_a_send = event.message() == Some("swallowing exception during message send");
    if event.level() == LogLevel::Error && of_a_send && event.log_source().ends_with("/user/receiver") {
      with(&self.0, |seen| seen.reports += 1);
    }
  }

  fn as_any(&self) -> &(dyn Any + marker::Send + Sync) {
    self
  }
}

struct Running {
  system: ActorSystem,
  receiver: ActorRef,
  sender: ActorRef,
}

#[derive(Default)]
struct Sends {
  running: Option<Running>,
  seen: Shared,
  next: i64,
  stopped: bool,
}

impl Sends {
  fn start(&mut self) {
    let mut settings = DispatchSettings::new();
    let kind = MailboxKind::Custom(Arc::new(Factory), MailboxSemantics::Unbounded);
    settings.define_mailbox(MAILBOX, MailboxDefinition::default()).set_mailbox_kind(MAILBOX, kind);
    let setup = ActorSystemSetup::empty().with_setup(settings);
    let mut system = ActorSystem::with_setup("SendFailureMbt", Arc::new(ChannelBoundary::new()), setup);
    let seen = Shared::default();
    system.set_event_sink(Arc::new(Reports(Arc::clone(&seen))));
    let props = |seen: &Shared, letters: bool| {
      let seen = Arc::clone(seen);
      if letters {
        Props::new(move || Letters(Arc::clone(&seen)))
      } else {
        Props::new(move || Sender(Arc::clone(&seen)))
      }
    };
    let listener = system.actor_of(props(&seen, true));
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
    let sender = system.actor_of(props(&seen, false));
    let receiver = {
      let seen = Arc::clone(&seen);
      let props = Props::new(move || Receiver(Arc::clone(&seen))).with_mailbox(MAILBOX);
      system.actor_of_named(props, "receiver").expect("a free name")
    };
    system.run_until_idle();
    *self = Self { running: Some(Running { system, receiver, sender }), seen, next: 0, stopped: false };
  }

  fn send(&mut self, from: &str, kind: &str) -> io::Result<()> {
    let id = self.next;
    self.next += 1;
    let running = self.running.as_mut().ok_or_else(|| io::Error::other("a walk starts the system first"))?;
    let to = running.receiver.clone();
    match from {
      | "outside" => {
        let message = message(kind, id)?;
        if catch_unwind(AssertUnwindSafe(|| to.tell(message, to.no_sender()))).is_err() {
          with(&self.seen, |seen| seen.sender_failures += 1);
        }
        // The dead letters reach their listener in a run. The stopped receiver
        // has nothing left to run.
        if self.stopped {
          running.system.run_until_idle();
        }
      },
      | "actor" => {
        running.sender.tell(Send { kind: kind.to_owned(), id, to }, running.sender.no_sender());
        running.system.run_until_idle();
      },
      | other => return Err(io::Error::other(format!("the driver does not know the sender `{other}`"))),
    }
    Ok(())
  }

  fn run(&mut self, stop: bool) -> io::Result<()> {
    let running = self.running.as_mut().ok_or_else(|| io::Error::other("a walk starts the system first"))?;
    running.system.run_until_idle();
    if stop {
      running.receiver.tell(PoisonPill, running.receiver.no_sender());
      running.system.run_until_idle();
      self.stopped = true;
    }
    Ok(())
  }
}

/// The text a step picked for `name`.
fn pick(step: &dyn StepView, name: &str) -> Result<String> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(String::deserialize(value.clone())?)
}

impl ReplayDriver for Sends {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | init if init.starts_with("init") => self.start(),
      | "sendFrom" => {
        let (sender, kind) = (pick(step, "sender")?, pick(step, "kind")?);
        self.send(&sender, &kind)?;
      },
      | "run_" => self.run(false)?,
      | "stop" => self.run(true)?,
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Sends {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Sends> for Observed {
  fn from_driver(driver: &Sends) -> Result<Self> {
    Ok(with(&driver.seen, |seen| seen.clone()))
  }
}

/// Replays the walks that start with the action `init` of the spec.
fn replay(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(Sends::default());
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(
      env!("CARGO_MANIFEST_DIR"),
      &(Config {
        test_name: format!("send_failure {init}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: None,
          init: Some(init.to_owned()),
          step: None,
          max_samples: Some(SAMPLES),
          max_steps: Some(STEPS),
          seed: SEED.to_owned(),
        },
      }),
      recorder,
    )
  } else {
    run_test(
      recorder,
      Config {
        test_name: format!("send_failure {init}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: None,
          init: Some(init.to_owned()),
          step: None,
          max_samples: Some(SAMPLES),
          max_steps: Some(STEPS),
          seed: SEED.to_owned(),
        },
      },
    )
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn send_failure_matches_quint_spec() {
  let walks = replay("init");
  assert!(walks.divergences.is_empty(), "the system diverges at {:?}", walks.divergences);
  let expected = ["init", "run_", "sendFrom", "stop"];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
}

/// Each broken rule must part from the system, and only in what it breaks.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn send_failure_rejects_each_mutant() {
  let uncaught = ("sendFrom", vec!["reports", "senderFailures"]);
  let ways = |ways: &[(&str, Vec<&str>)]| -> BTreeSet<(String, Vec<String>)> {
    ways
      .iter()
      .map(|(action, fields)| ((*action).to_owned(), fields.iter().map(|f| (*f).to_owned()).collect()))
      .collect()
  };
  for (mutant, expected) in [
    ("initReachesSender", ways(slice::from_ref(&uncaught))),
    ("initDeadLettersOutside", ways(&[uncaught])),
    // The lost message is missed when the receiver runs: before it stops, or
    // after a message of the other actor. A step of its own would show it too,
    // but only with a message queued ahead of the failure, which no walk of this
    // seed has.
    ("initMailboxStuck", ways(&[("sendFrom", vec!["handled"]), ("stop", vec!["handled"])])),
  ] {
    assert_eq!(replay(mutant).divergences, expected, "`{mutant}` diverges only in what it breaks");
  }
}
