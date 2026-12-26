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

//! 1:1 MBT replay of `../kernel/specs/interface/tail_chopping_router_contract.qnt` (#1254) against
//! `ActorSystem` + `TailChoppingGroup`.

use core::time::Duration;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::GroupKind;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::GroupRouterConfig;
use fraktor_actor_kernel::kernel::routing::AskTimeoutException;
use fraktor_actor_port::Clock;
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelRequest {
  routee_count: usize,
  asked_count: usize,
  deliveries: usize,
  outcome: String,
}

#[derive(Debug, Deserialize)]
struct Step {
  action: String,
  req: ModelRequest,
}

/// The variables of a request the replay reads back from the group after a step.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
  asked_count: usize,
  deliveries: usize,
  outcome: String,
}

impl Observed {
  fn of(req: &ModelRequest) -> Self {
    Self { asked_count: req.asked_count, deliveries: req.deliveries, outcome: req.outcome.clone() }
  }
}

/// Where a replay leaves the model: a step whose state the group shows differently, or a step
/// the replay cannot drive.
#[derive(Debug, PartialEq, Eq)]
enum Departure {
  Diverged { step: usize, action: String, actual: Observed, model: Observed },
  CannotReplay(String),
}

#[derive(Default)]
struct ManualClock(Mutex<Duration>);

impl ManualClock {
  fn advance(&self, delta: Duration) {
    let mut now = self.0.lock().unwrap();
    *now = now.saturating_add(delta);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

struct CapturedReplyActor {
  asked: Arc<AtomicUsize>,
  reply_senders: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for CapturedReplyActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.asked.fetch_add(1, Ordering::SeqCst);
    self.reply_senders.lock().unwrap().push(context.sender());
    Ok(())
  }
}

fn replay_trace(steps: &[Step]) -> Result<(), Box<Departure>> {
  let routee_count = steps[0].req.routee_count;

  let clock = Arc::new(ManualClock::default());
  let mut system = ActorSystem::with_setup(
    "TailChoppingMbt",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())),
  );

  let asked = Arc::new(AtomicUsize::new(0));
  let reply_senders: Arc<Mutex<Vec<ActorRef>>> = Arc::default();
  let mut paths = Vec::with_capacity(routee_count);
  for _ in 0..routee_count {
    let actor = system.actor_of(Props::new({
      let asked = asked.clone();
      let reply_senders = reply_senders.clone();
      move || CapturedReplyActor { asked: asked.clone(), reply_senders: reply_senders.clone() }
    }));
    paths.push(actor.path().to_string());
  }

  let deliveries: Arc<Mutex<Vec<Message>>> = Arc::default();
  let probe = system.function_ref("probe", {
    let deliveries = deliveries.clone();
    move |_, msg| deliveries.lock().unwrap().push(msg)
  });

  let interval = Duration::from_millis(50);
  let within = Duration::from_millis(300);
  let group = system.actor_of(
    Props::empty().with_group_router(GroupRouterConfig::new(GroupKind::TailChopping { within, interval }, paths)),
  );
  system.run_until_idle();

  for (index, step) in steps.iter().enumerate().skip(1) {
    match step.action.as_str() {
      | "startRequest" => {
        group.tell("work", probe.clone());
        system.run_until_idle();
      },
      | "intervalTick" => {
        clock.advance(interval);
        system.run_until_idle();
      },
      | "routeeReplies" => {
        let sender = {
          let mut senders = reply_senders.lock().unwrap();
          if senders.len() > 1 {
            senders.remove(0)
          } else {
            senders.first().cloned().expect("at least one asked routee")
          }
        };
        sender.tell("ok", probe.clone());
        system.run_until_idle();
      },
      | "withinExpires" => {
        clock.advance(within);
        system.run_until_idle();
      },
      | other => return Err(Box::new(Departure::CannotReplay(format!("unknown action {other}")))),
    }

    let got_asked = asked.load(Ordering::SeqCst);
    let got_deliveries = deliveries.lock().unwrap().len();
    let got_outcome = match deliveries.lock().unwrap().first() {
      | None => "pending",
      | Some(msg)
        if msg.downcast_ref::<Status>().and_then(Status::cause).is_some_and(|c| c.is::<AskTimeoutException>()) =>
      {
        "timeout"
      },
      | Some(_) => "reply",
    };

    let actual = Observed { asked_count: got_asked, deliveries: got_deliveries, outcome: got_outcome.to_owned() };
    let model = Observed::of(&step.req);
    if actual != model {
      return Err(Box::new(Departure::Diverged { step: index, action: step.action.clone(), actual, model }));
    }
  }
  Ok(())
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  fast_first_reply_cancels_timers_test: Vec<Step>,
  backup_request_on_interval_test: Vec<Step>,
  within_timeout_after_exhaustion_test: Vec<Step>,
  late_reply_ignored_test: Vec<Step>,
  bug_duplicate_delivery_test: Vec<Step>,
  bug_sends_after_complete_test: Vec<Step>,
}

#[test]
fn tail_chopping_router_matches_quint_spec() {
  let traces: Traces = itf::from_str(include_str!("tail_chopping_router_traces.json")).expect("parse traces");
  for (name, steps) in [
    ("fastFirstReplyCancelsTimersTest", &traces.fast_first_reply_cancels_timers_test),
    ("backupRequestOnIntervalTest", &traces.backup_request_on_interval_test),
    ("withinTimeoutAfterExhaustionTest", &traces.within_timeout_after_exhaustion_test),
    ("lateReplyIgnoredTest", &traces.late_reply_ignored_test),
  ] {
    assert!(!steps.is_empty(), "{name} must not be empty");
    replay_trace(steps).unwrap_or_else(|err| panic!("positive trace {name} failed: {err:?}"));
  }
}

#[test]
fn tail_chopping_router_rejects_broken_mutants() {
  // The mutant delivers a second reply after the request completed; the group delivers only the
  // first, so the replay parts at the late reply with one delivery.
  let m1: Traces =
    itf::from_str(include_str!("tail_chopping_router_duplicate_delivery_traces.json")).expect("parse m1");
  let steps = &m1.bug_duplicate_delivery_test;
  assert_eq!(
    replay_trace(steps),
    Err(Box::new(Departure::Diverged {
      step: 3,
      action: String::from("routeeReplies"),
      actual: Observed { deliveries: 1, ..Observed::of(&steps[3].req) },
      model: Observed { asked_count: 1, deliveries: 2, outcome: String::from("reply") },
    }))
  );
  // The mutant keeps asking routees after the first reply; the group stops, so the replay parts
  // at the next interval tick with one routee asked.
  let m2: Traces =
    itf::from_str(include_str!("tail_chopping_router_sends_after_complete_traces.json")).expect("parse m2");
  let steps = &m2.bug_sends_after_complete_test;
  assert_eq!(
    replay_trace(steps),
    Err(Box::new(Departure::Diverged {
      step: 3,
      action: String::from("intervalTick"),
      actual: Observed { asked_count: 1, ..Observed::of(&steps[3].req) },
      model: Observed { asked_count: 2, deliveries: 1, outcome: String::from("reply") },
    }))
  );
}
