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

//! Replays the named runs of `../kernel/specs/interface/top_level_attach_contract.qnt` on an actor system.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics};
use fraktor_actor_kernel::kernel::actor::logging::{Error, LogEvent};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::message_queue::{MessageQueue, MessageQueueFactory, UnboundedQueue};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_port::sync::LockFactory;
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::panic;
const ERROR_MAILBOX: &str = "error-mailbox";
const COUNTED_MAILBOX: &str = "counted-mailbox";
const ROUTEE_ERROR_MAILBOX: &str = "routee-error-mailbox";
const ACTOR_NAME: &str = "top";

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  returned: bool,
  started: i64,
  init_failures: i64,
  terminated: bool,
  delivered: Vec<i64>,
  dead_letters: Vec<i64>,
  system_down: bool,
  queue_built: i64,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  obs: Observation,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  starts_in_the_guardian_turn_test: Vec<Step>,
  queue_failure_returns_the_handle_test: Vec<Step>,
  queue_is_built_in_the_guardian_turn_test: Vec<Step>,
  queue_failure_fails_initialization_test: Vec<Step>,
  pool_starts_in_the_guardian_turn_test: Vec<Step>,
  routee_refusal_returns_the_handle_test: Vec<Step>,
  routee_refusal_fails_the_guardian_test: Vec<Step>,
  system_starts_in_the_guardian_turn_test: Vec<Step>,
  system_queue_failure_returns_the_handle_test: Vec<Step>,
  system_queue_failure_fails_initialization_test: Vec<Step>,
  system_routee_refusal_fails_the_guardian_test: Vec<Step>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: Observation,
  actual: Observation,
}

/// The queue factory of `SupervisorSpec.Mailbox`, whose `create` throws.
/// Counts the queues it is asked for and throws for each.
struct ThrowingQueue(Arc<AtomicUsize>);

impl MessageQueueFactory for ThrowingQueue {
  fn create_queue(&self, _: &dyn LockFactory) -> Arc<dyn MessageQueue> {
    self.0.fetch_add(1, Ordering::SeqCst);
    panic::panic_any("deliberate test failure")
  }
}

/// Counts the queues it builds.
struct CountedQueue(Arc<AtomicUsize>);

impl MessageQueueFactory for CountedQueue {
  fn create_queue(&self, locks: &dyn LockFactory) -> Arc<dyn MessageQueue> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Arc::new(UnboundedQueue::new(locks))
  }
}

/// Builds the first queue, the pool head's, and throws for every later one,
/// a routee's.
struct ThrowsAfterTheHead(AtomicUsize);

impl MessageQueueFactory for ThrowsAfterTheHead {
  fn create_queue(&self, locks: &dyn LockFactory) -> Arc<dyn MessageQueue> {
    if self.0.fetch_add(1, Ordering::SeqCst) > 0 {
      panic::panic_any("deliberate test failure")
    }
    Arc::new(UnboundedQueue::new(locks))
  }
}

#[derive(Default)]
struct Seen {
  started: i64,
  init_failures: i64,
  delivered: Vec<i64>,
  dead_letters: Vec<i64>,
}

struct Recorder(Arc<Mutex<Seen>>);

impl Actor for Recorder {
  fn pre_start(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.0.lock().unwrap().started += 1;
    Ok(())
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let sent = *message.downcast_ref::<i64>().expect("the replay sends numbers");
    self.0.lock().unwrap().delivered.push(sent);
    Ok(())
  }
}

struct Replay {
  system: ActorSystem,
  seen: Arc<Mutex<Seen>>,
  attached: Option<Result<ActorRef, String>>,
  sent: i64,
  built: Arc<AtomicUsize>,
}

impl Replay {
  /// `refuse_routees` deploys the routees of `/user/top` to a dispatcher
  /// that does not exist.
  fn new(refuse_routees: bool) -> Self {
    let mut settings = DispatchSettings::new();
    let built = Arc::new(AtomicUsize::new(0));
    settings.set_mailbox_kind(
      ERROR_MAILBOX,
      MailboxKind::Custom(Arc::new(ThrowingQueue(Arc::clone(&built))), MailboxSemantics::Unbounded),
    );
    settings.set_mailbox_kind(
      COUNTED_MAILBOX,
      MailboxKind::Custom(Arc::new(CountedQueue(Arc::clone(&built))), MailboxSemantics::Unbounded),
    );
    settings.set_mailbox_kind(
      ROUTEE_ERROR_MAILBOX,
      MailboxKind::Custom(Arc::new(ThrowsAfterTheHead(AtomicUsize::new(0))), MailboxSemantics::Unbounded),
    );
    let refused = DeploymentSection { dispatcher: "absent".to_string().into(), ..DeploymentSection::empty() };
    let sections = refuse_routees.then(|| ("/top/*".to_string(), refused));
    let deployer = Deployer::from_sections(sections).expect("the deployment is valid");
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      "TopLevelAttach",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty().with_setup(settings).with_setup(deployer),
      Arc::new(UnwindCatcher),
    );
    let seen = Arc::new(Mutex::new(Seen::default()));
    let errors = system.function_ref("initFailures", {
      let seen = Arc::clone(&seen);
      move |_: Option<&ActorRef>, message: Message| {
        if let Some(event) = message.downcast_ref::<Error>() {
          if event.log_source().ends_with(&format!("/{ACTOR_NAME}"))
            && event.cause_name() == Some("ActorInitializationException")
          {
            seen.lock().unwrap().init_failures += 1;
          }
        }
      }
    });
    let letters = system.function_ref("deadLetters", {
      let seen = Arc::clone(&seen);
      move |_: Option<&ActorRef>, message: Message| {
        if let Some(letter) = message.downcast_ref::<DeadLetter>() {
          if letter.recipient().path().name() == ACTOR_NAME {
            if let Some(sent) = letter.message().downcast_ref::<i64>() {
              seen.lock().unwrap().dead_letters.push(*sent);
            }
          }
        }
      }
    });
    assert!(system.event_stream().subscribe(Some(errors), EventClass::of::<Error>()));
    assert!(system.event_stream().subscribe(Some(letters), EventClass::of::<DeadLetter>()));
    system.run_until_idle();
    Self { system, seen, attached: None, sent: 0, built }
  }

  fn attach_below(&mut self, below: Below, props: Props) {
    let attached = match below {
      | Below::User => self.system.try_actor_of(props, Some(ACTOR_NAME)),
      | Below::System => self.system.system_actor_of(props, ACTOR_NAME),
    };
    self.attached = Some(attached.map_err(|error| error.to_string()));
  }

  fn attach(&mut self, below: Below, fails: bool) {
    let recorder = Arc::clone(&self.seen);
    let props = Props::new(move || Recorder(Arc::clone(&recorder)));
    let props = props.with_mailbox(if fails { ERROR_MAILBOX } else { COUNTED_MAILBOX });
    self.attach_below(below, props);
  }

  /// A refused routee below /user is refused by the deployment for its
  /// path; below /system, whose children the deployment does not reach, by
  /// a queue that throws for the routee.
  fn attach_pool(&mut self, below: Below, refused: bool) {
    let recorder = Arc::clone(&self.seen);
    let props = Props::new(move || Recorder(Arc::clone(&recorder)));
    let props = if refused && below == Below::System { props.with_mailbox(ROUTEE_ERROR_MAILBOX) } else { props };
    let pool = RouterConfig::new(PoolKind::RoundRobin, 1);
    self.attach_below(below, props.with_router(pool));
  }

  fn tell(&mut self) {
    self.sent += 1;
    let actor = self.handle().expect("tell follows an attached actor").clone();
    actor.tell(self.sent, self.system.dead_letters());
  }

  fn handle(&self) -> Option<&ActorRef> {
    self.attached.as_ref().and_then(|attached| attached.as_ref().ok())
  }

  fn observe(&self) -> Observation {
    let seen = self.seen.lock().unwrap();
    Observation {
      returned: self.handle().is_some(),
      started: seen.started,
      init_failures: seen.init_failures,
      terminated: self.handle().is_some_and(|actor| self.system.is_actor_terminated(actor)),
      delivered: seen.delivered.clone(),
      dead_letters: seen.dead_letters.clone(),
      system_down: self.system.is_terminated(),
      queue_built: i64::try_from(self.built.load(Ordering::SeqCst)).expect("few queues are built"),
    }
  }
}

/// The guardian the replay attaches the actor below.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Below {
  User,
  System,
}

fn replay(steps: &[Step]) -> Result<(), Box<Difference>> {
  let mut replay = Replay::new(steps.iter().any(|step| step.action == "attachPoolWith(true)"));
  for step in steps {
    match step.action.as_str() {
      | "init" => {},
      | "attachWith(false)" => replay.attach(Below::User, false),
      | "attachWith(true)" => replay.attach(Below::User, true),
      | "attachPoolWith(false)" => replay.attach_pool(Below::User, false),
      | "attachPoolWith(true)" => replay.attach_pool(Below::User, true),
      | "attachSystemWith(false)" => replay.attach(Below::System, false),
      | "attachSystemWith(true)" => replay.attach(Below::System, true),
      | "attachSystemPoolWith(false)" => replay.attach_pool(Below::System, false),
      | "attachSystemPoolWith(true)" => replay.attach_pool(Below::System, true),
      | "tell" => replay.tell(),
      | "drive" => replay.system.run_until_idle(),
      | action => panic!("unrecognized top_level_attach action {action}"),
    }
    let actual = replay.observe();
    if actual != step.obs {
      return Err(Box::new(Difference { action: step.action.clone(), model: step.obs.clone(), actual }));
    }
  }
  Ok(())
}

#[test]
fn top_level_attach_replays_its_runs() {
  let traces: Traces = itf::from_str(include_str!("top_level_attach_traces.json")).unwrap();
  for trace in [
    traces.starts_in_the_guardian_turn_test,
    traces.queue_failure_returns_the_handle_test,
    traces.queue_is_built_in_the_guardian_turn_test,
    traces.queue_failure_fails_initialization_test,
    traces.pool_starts_in_the_guardian_turn_test,
    traces.routee_refusal_returns_the_handle_test,
    traces.routee_refusal_fails_the_guardian_test,
    traces.system_starts_in_the_guardian_turn_test,
    traces.system_queue_failure_returns_the_handle_test,
    traces.system_queue_failure_fails_initialization_test,
    traces.system_routee_refusal_fails_the_guardian_test,
  ] {
    assert!(!trace.is_empty());
    replay(&trace).unwrap();
  }
}

// Negative control: the trace of a system that refuses an actor whose queue
// throws, as the port did before the creation became asynchronous.
#[test]
fn top_level_attach_rejects_a_refused_queue_failure() {
  let traces: Traces = itf::from_str(include_str!("top_level_attach_refuse_queue_traces.json")).unwrap();
  let difference = replay(&traces.queue_failure_returns_the_handle_test).unwrap_err();
  assert_eq!(difference.action, "attachWith(true)");
  assert!(!difference.model.returned);
  assert!(difference.actual.returned);
}

// Negative control: the trace of a system that refuses a top-level pool whose
// routee is refused, as the port did before the routees were created in the
// user guardian's turn.
#[test]
fn top_level_attach_rejects_a_refused_pool() {
  let traces: Traces = itf::from_str(include_str!("top_level_attach_refuse_pool_traces.json")).unwrap();
  let difference = replay(&traces.routee_refusal_returns_the_handle_test).unwrap_err();
  assert_eq!(difference.action, "attachPoolWith(true)");
  assert!(!difference.model.returned);
  assert!(difference.actual.returned);
}

// Negative control: the trace of a system that refuses a system actor whose
// queue throws, as the port did before `system_actor_of` attached its child
// in the system guardian's turn.
#[test]
fn top_level_attach_rejects_a_refused_system_queue_failure() {
  let traces: Traces = itf::from_str(include_str!("top_level_attach_refuse_system_queue_traces.json")).unwrap();
  let difference = replay(&traces.system_queue_failure_returns_the_handle_test).unwrap_err();
  assert_eq!(difference.action, "attachSystemWith(true)");
  assert!(!difference.model.returned);
  assert!(difference.actual.returned);
}

// Negative control: the trace of a system that builds the queue of an
// attached actor when the handle returns, as the port did before the
// guardian built it in its own turn.
#[test]
fn top_level_attach_rejects_a_queue_built_at_attach() {
  let traces: Traces = itf::from_str(include_str!("top_level_attach_build_at_attach_traces.json")).unwrap();
  let difference = replay(&traces.queue_is_built_in_the_guardian_turn_test).unwrap_err();
  assert_eq!(difference.action, "attachWith(false)");
  assert_eq!(difference.model.queue_built, 1);
  assert_eq!(difference.actual.queue_built, 0);
}
