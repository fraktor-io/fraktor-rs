// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replay of `specs/interface/remote_flush_on_shutdown_contract.qnt` on the [`FlushOnShutdown`] actor of
//! a system whose own scheduler delivers the timeout (#2802).

use std::{
  sync::{
    atomic::{AtomicU32, Ordering},
    Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, ActorIdentity, Identify},
  dispatch::INTERNAL_DISPATCHER_ID,
  timing::timeout::Timeout,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  control::UniqueAddress,
  flush::{FlushCompletion, FlushOnShutdown, FlushedAssociation},
  serialization::artery::ActorSystemTerminatingAck,
};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};

use crate::support::{drive, is_cache_mode, replay_cached, Picks, Replayed, TestNode, TestTime};

const TIMEOUT: Duration = Duration::from_secs(1);
/// A bit more than half of the timeout, so that the tick after the timeout falls into the second half.
const HALF: Duration = Duration::from_millis(520);
/// How long the test waits for a system on threads.
const LIMIT: Duration = Duration::from_secs(10);

/// The system of a name of the spec. `c` is a new incarnation of `a`.
fn peer(name: &str) -> UniqueAddress {
  let (host, uid) = match name {
    | "a" => ("a", 1),
    | "b" => ("b", 2),
    | "c" => ("a", 3),
    | other => panic!("the spec has no system `{other}`"),
  };
  UniqueAddress::new(Address::with_host_port("pekko", "peer", host, 25520), uid)
}

struct Association {
  /// `None` before the handshake.
  peer: Option<UniqueAddress>,
  /// `None` when the hint fails.
  acks: Option<u32>,
  hinted: Arc<AtomicU32>,
}

impl FlushedAssociation for Association {
  fn send_termination_hint(&self, reply_to: &ActorRef) -> Result<u32, ActorError> {
    assert_eq!(reply_to.path().name(), "remoteFlushOnShutdown");
    let acks = self.acks.ok_or_else(|| ActorError::message("no hint"))?;
    self.hinted.fetch_add(1, Ordering::SeqCst);
    Ok(acks)
  }

  fn unique_remote_address(&self) -> Option<UniqueAddress> {
    self.peer.clone()
  }
}

struct Harness {
  /// Whether the replay drives the system, or threads run it.
  driven: bool,
  node: TestNode,
  halves: u32,
  flush: Option<(ActorRef, FlushCompletion)>,
  hinted: Arc<AtomicU32>,
}

impl Harness {
  fn new(driven: bool) -> Self {
    let node = if driven { TestNode::driven("flush") } else { TestNode::threaded("flush") };
    Self { driven, node, halves: 0, flush: None, hinted: Arc::default() }
  }

  /// `acks` of each system as the spec counts them: -1 for an open handshake.
  fn start(&mut self, acks: [(&str, i64); 2]) {
    let associations = acks.map(|(name, acks)| Association {
      peer: (acks >= 0).then(|| peer(name)),
      acks: Some(u32::try_from(acks).unwrap_or(1)),
      hinted: Arc::clone(&self.hinted),
    });
    self.flush(associations);
  }

  fn flush(&mut self, associations: [Association; 2]) {
    let done = FlushCompletion::new();
    let timeout = if self.driven { TIMEOUT } else { TestTime::dilated(TIMEOUT) };
    let associations =
      associations.into_iter().map(|association| Arc::new(association) as Arc<dyn FlushedAssociation>).collect();
    let props = FlushOnShutdown::props(done.clone(), timeout, associations).expect("two associations");
    let props = props.with_dispatcher(INTERNAL_DISPATCHER_ID);
    let actor = self.node.system.system_actor_of(props, "remoteFlushOnShutdown").expect("a free name");
    self.flush = Some((actor, done));
  }

  fn is_running(&self) -> bool {
    self.flush.as_ref().is_some_and(|(actor, _)| !self.node.system.is_actor_terminated(actor))
  }

  /// On threads the first half passes unseen, and the second one ends with the timeout.
  fn pass_half(&mut self) {
    self.halves += 1;
    if self.driven {
      self.node.advance(HALF);
    } else if self.halves == 2 {
      self.await_end();
    }
  }

  fn await_end(&self) {
    let limit = Instant::now() + TestTime::dilated(LIMIT);
    while self.is_running() {
      assert!(Instant::now() < limit, "the actor ends in time");
      thread::sleep(TestTime::dilated(Duration::from_millis(1)));
    }
  }

  /// Waits until the actor has done everything that it was asked for so far.
  fn settle(&mut self) {
    if self.driven {
      self.node.system.run_until_idle();
    } else if let Some((actor, _)) = &self.flush {
      let limit = TestTime::dilated(LIMIT);
      let answer = actor.ask_with_timeout(Identify::new(()), Timeout::new(limit)).try_await_result(limit);
      // Only a live actor answers with itself. Any other answer means that it is on its way out.
      let lives = answer.is_ok_and(|it| it.downcast_ref::<ActorIdentity>().is_some_and(|it| it.actor_ref().is_some()));
      if !lives {
        self.await_end();
      }
    }
  }

  fn actor(&self) -> &ActorRef {
    &self.flush.as_ref().expect("the flush has started").0
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | init if init.starts_with("init") => {
        self.node.system.terminate();
        *self = Self::new(self.driven);
      },
      | "start" => self.start([("a", picks.get("a")), ("b", picks.get("b"))]),
      | "startFails" => self.flush(["a", "b"].map(|name| Association {
        peer: Some(peer(name)),
        acks: None,
        hinted: Arc::clone(&self.hinted),
      })),
      | "ack" => {
        let ack = ActorSystemTerminatingAck::new(peer(&picks.get::<String>("from")));
        self.actor().tell(ack, self.actor().no_sender());
      },
      | "halfPasses" => self.pass_half(),
      | "stopFromOutside" => {
        let actor = self.actor().clone();
        self.node.system.stop(&actor);
        if !self.driven {
          self.await_end();
        }
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.settle();
  }

  fn observe(&self) -> Value {
    let completion = match self.flush.as_ref().and_then(|(_, done)| done.outcome()) {
      | None => "pending",
      | Some(Ok(())) => "succeeded",
      | Some(Err(_)) => "failed",
    };
    json!({ "s": { "hinted": self.hinted.load(Ordering::SeqCst), "running": self.is_running(), "completion": completion } })
  }
}

fn config(init: &str, max_samples: usize) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_flush_on_shutdown {init}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_flush_on_shutdown_contract.qnt".into(),
      main: None,
      init: Some(init.to_owned()),
      step: Some("step".to_owned()),
      max_samples: Some(max_samples),
      max_steps: Some(12),
      seed: "0x2802".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_flush_on_shutdown_matches_quint_spec() {
  let (driver, log) = drive("init", Harness::new(true));
  let outcome = if is_cache_mode() {
    replay_cached(driver, "remote_flush_on_shutdown_contract/init")
  } else {
    run_test(driver, config("init", 200))
  };
  let actions = log.assert_followed(outcome);
  assert_eq!(
    actions,
    ["ack", "halfPasses", "init", "start", "startFails", "stopFromOutside"].map(str::to_owned).into()
  );
}

/// The same walks on threads: the dispatcher starts the actor, and the scheduler ends the wait.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_flush_on_shutdown_matches_quint_spec_on_threads() {
  let (driver, log) = drive("init", Harness::new(false));
  let outcome = if is_cache_mode() {
    replay_cached(driver, "remote_flush_on_shutdown_contract/init")
  } else {
    run_test(driver, config("init", 20))
  };
  let actions = log.assert_followed(outcome);
  assert_eq!(
    actions,
    ["ack", "halfPasses", "init", "start", "startFails", "stopFromOutside"].map(str::to_owned).into()
  );
}

/// Every walk below breaks one rule. The replay must stop at the action the rule is about, and only on
/// what it governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_flush_on_shutdown_rejects_each_mutant() {
  let ends = ["s.running", "s.completion"].as_slice();
  for (init, action, governed) in [
    ("initForgetsSystemsThatOweNothing", "ack", ends),
    ("initStrangerEndsTheFlush", "ack", ends),
    ("initSkipsUnknownPeers", "start", &["s.hinted"]),
    ("initTimeoutFails", "halfPasses", &["s.completion"]),
    ("initHidesTheFailedHint", "startFails", &["s.completion"]),
    ("initOutsideStopKeepsWaiting", "stopFromOutside", &["s.completion"]),
  ] {
    let (driver, log) = drive(init, Harness::new(true));
    let entry_id = format!("remote_flush_on_shutdown_contract/{init}");
    let outcome = if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(init, 200)) };
    log.assert_rejected(outcome, &[action], governed);
  }
}
