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

//! Replay of `crates/remote/kernel/specs/boundary/outbound_streams_boundary.qnt` on a real actor system (#2802).

use std::{
  array,
  collections::BTreeSet,
  mem::take,
  sync::{Arc, Condvar, Mutex},
  thread::{self, JoinHandle},
};

use fraktor_remote_kernel::kernel::artery::outbound::{OutboundListener, TransportKillSwitch};
use fraktor_remote_kernel_domain::framing::StreamId;
use fraktor_stream_kernel::kernel::error::StreamError;
use quint_connect::runner::{run_test, Config, RunConfig};
use serde::Deserialize;
use serde_json::{json, Value};

use super::{
  super::remote_tls::{drive, drive_broken_watched, is_cache_mode, patience, replay_cached, Picks, Replayed, Watch},
  eventually,
  outbound_starts::{streams, swallow, Message, Streams, CONTROL_QUEUE, ORDINARY_QUEUE},
  Adaptor, Node,
};

const CONTROL: usize = 0;
const ORDINARY: usize = 1;
/// The second lane of the ordinary stream.
const LATER: usize = 2;
const QUEUES: [usize; 3] = [CONTROL_QUEUE, ORDINARY_QUEUE, ORDINARY_QUEUE + 1];

fn index(stream: StreamId) -> usize {
  usize::from(stream != StreamId::Control)
}

/// A value of a sum type without fields.
#[derive(Deserialize)]
struct Variant {
  tag: String,
}

fn picked_lane(picks: &Picks<'_>) -> usize {
  match picks.get::<Variant>("lane").tag.as_str() {
    | "Control" => CONTROL,
    | "Ordinary" => ORDINARY,
    | other => panic!("unknown stream `{other}`"),
  }
}

/// Holds each start of a stream between its claim and its run.
#[derive(Default)]
struct Gate {
  /// How many starts have come, and how many may go on, for each stream.
  starts: Mutex<([usize; 2], [usize; 2])>,
  changed: Condvar,
}

impl Gate {
  fn pass(&self, lane: usize) {
    let mut starts = self.starts.lock().expect("gate");
    starts.0[lane] += 1;
    let (mut starts, timeout) =
      self.changed.wait_timeout_while(starts, patience() * 2, |(_, permits)| permits[lane] == 0).expect("gate");
    assert!(!timeout.timed_out(), "nobody lets the stream start");
    starts.1[lane] -= 1;
  }

  fn permit(&self, permits: [usize; 2]) {
    self.starts.lock().expect("gate").1 = permits;
    self.changed.notify_all();
  }

  fn come(&self) -> [usize; 2] {
    self.starts.lock().expect("gate").0
  }
}

#[derive(Clone, Copy, Default)]
struct Heard {
  delivered: [usize; 3],
  restarts: [usize; 2],
  dropped: usize,
  quarantines: usize,
  terminations: usize,
}

#[derive(Default)]
struct Told(Mutex<Heard>);

impl Told {
  fn hear(&self, change: impl FnOnce(&mut Heard)) {
    change(&mut self.0.lock().expect("told"));
  }

  fn heard(&self) -> Heard {
    *self.0.lock().expect("told")
  }
}

impl OutboundListener<Message> for Told {
  fn dropped(&self, _: StreamId, pending: Vec<Message>) {
    let counted = pending.iter().filter(|message| matches!(message, Message::Counted | Message::Later)).count();
    self.hear(|heard| heard.dropped += counted);
  }

  fn restarts(&self, stream: StreamId, _: Option<&StreamError>) {
    self.hear(|heard| heard.restarts[index(stream)] += 1);
  }

  fn quarantine(&self, _: String) {
    self.hear(|heard| heard.quarantines += 1);
  }

  fn terminate(&self, _: StreamId, _: &StreamError) {
    self.hear(|heard| heard.terminations += 1);
  }
}

/// The streams of one walk.
struct Walk {
  streams: Streams,
  switch: TransportKillSwitch,
  told: Arc<Told>,
  gate: Arc<Gate>,
  refused: [usize; 3],
  hinted: u32,
  /// The callers that wait at the gate with a claim.
  starting: [Option<JoinHandle<()>>; 2],
}

impl Walk {
  fn new(node: &Node) -> Self {
    let (switch, told, gate) = (TransportKillSwitch::new(), Arc::new(Told::default()), Arc::new(Gate::default()));
    let encoder = {
      let (told, gate) = (Arc::clone(&told), Arc::clone(&gate));
      move |stream| {
        let (lane, told) = (index(stream), Arc::clone(&told));
        gate.pass(lane);
        swallow(move |message| {
          let lane = if message == Message::Later { LATER } else { lane };
          told.hear(|heard| heard.delivered[lane] += 1);
        })
      }
    };
    let streams = streams(
      node,
      2,
      node.system().execution_context(),
      &switch,
      Arc::clone(&told) as Arc<dyn OutboundListener<Message>>,
      encoder,
    );
    Self { streams, switch, told, gate, refused: [0; 3], hinted: 0, starting: array::from_fn(|_| None) }
  }

  /// Lets another caller do `call`, up to the end of it or to the start of a stream.
  fn call(&mut self, lane: usize, call: impl FnOnce(&Streams) + Send + 'static) {
    let (streams, before) = (Arc::clone(&self.streams), self.gate.come());
    let caller = thread::spawn(move || call(&streams));
    eventually("the call neither ends nor starts a stream", || caller.is_finished() || self.gate.come() != before);
    if self.gate.come() == before {
      caller.join().expect("the call");
    } else if let Some(first) = self.starting[lane].replace(caller) {
      // Only a broken version has two callers at the gate.
      drop(first);
    }
  }

  fn offer(&mut self, lane: usize) {
    let (answer, queue) = (Arc::new(Mutex::new(None)), QUEUES[lane]);
    let (stream, message) = if lane == LATER { (ORDINARY, Message::Later) } else { (lane, Message::Counted) };
    let given = Arc::clone(&answer);
    self.call(stream, move |streams| {
      let result = streams.offer(queue, message);
      *given.lock().expect("answer") = Some(result.is_ok());
    });
    if *answer.lock().expect("answer") == Some(false) {
      self.refused[lane] += 1;
    }
  }

  /// Lets the caller at the gate of `lane` go on, up to the end of its call.
  fn finish(&mut self, lane: usize, permits: [usize; 2]) {
    self.gate.permit(permits);
    self.starting[lane].take().expect("a caller at the gate").join().expect("the call");
    self.gate.permit([0; 2]);
  }

  /// The queue of a stream that stays down refuses messages. The peer cannot see when that begins.
  fn is_down(&self, lane: usize) -> bool {
    self.streams.offer(QUEUES[lane], Message::Probe).is_err()
  }

  fn fail(&self, lane: usize) {
    let before = self.told.heard();
    self.streams.offer(QUEUES[lane], Message::Poison).expect("a running stream");
    eventually("the stream does not end", || {
      let heard = self.told.heard();
      let stays_down = self.switch.is_shutdown() || heard.terminations > before.terminations;
      heard.restarts[lane] > before.restarts[lane] || (stays_down && self.is_down(lane))
    });
  }

  /// The later lane may outlive the news of the end of its stream. Once the stream has run, its queue is down until
  /// the next start.
  fn await_the_end_of_the_later_lane(&self) {
    if self.gate.come()[ORDINARY] > 0 {
      eventually("the later lane does not end", || self.is_down(LATER));
    }
  }

  fn hint(&mut self) {
    self.hinted += self.streams.send_to_running(false, || Message::Probe);
  }

  fn abort(&self) {
    self.switch.abort_streams();
    for lane in [CONTROL, ORDINARY, LATER] {
      eventually("the stream does not end", || self.is_down(lane));
    }
  }

  fn observer(&self) -> impl Fn() -> Value {
    let (told, gate, switch) = (Arc::clone(&self.told), Arc::clone(&self.gate), self.switch.clone());
    let (refused, hinted) = (self.refused, self.hinted);
    move || {
      let (heard, starts) = (told.heard(), gate.come());
      let lane = |lane: usize| {
        json!({
          "starts": starts[lane],
          "delivered": heard.delivered[lane],
          "refused": refused[lane],
          "restarts": heard.restarts[lane],
        })
      };
      json!({ "state": {
        "control": lane(CONTROL),
        "ordinary": lane(ORDINARY),
        "later": { "delivered": heard.delivered[LATER], "refused": refused[LATER] },
        "hinted": hinted,
        "isShutdown": switch.is_shutdown(),
        "dropped": heard.dropped,
        "quarantines": heard.quarantines,
        "terminations": heard.terminations,
      } })
    }
  }
}

impl Drop for Walk {
  fn drop(&mut self) {
    // A walk may end while a caller is at the gate.
    assert!(self.switch.begin_shutdown() || self.switch.is_shutdown());
    self.gate.permit([usize::MAX / 2; 2]);
    for caller in take(&mut self.starting).into_iter().flatten() {
      drop(caller.join());
    }
    self.switch.abort_streams();
  }
}

struct Harness {
  node: Node,
  walk: Walk,
}

impl Harness {
  fn new() -> Self {
    let node = Node::start(Adaptor::Std);
    Self { walk: Walk::new(&node), node }
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    let walk = &mut self.walk;
    match action {
      | "init" => self.walk = Walk::new(&self.node),
      | "associate" | "mutantStartTwice" => walk.call(CONTROL, |streams| drop(streams.associate())),
      | "finishAssociate" => walk.finish(CONTROL, [1, 1]),
      | "offer" | "mutantRestartAfterShutdown" => walk.offer(picked_lane(picks)),
      | "finishRestart" | "mutantRunAfterShutdown" => {
        let lane = picked_lane(picks);
        walk.finish(lane, array::from_fn(|other| usize::from(other == lane)));
      },
      | "offerLater" | "mutantRestartByLater" => walk.offer(LATER),
      | "broadcast" | "mutantHintLazyStream" => walk.hint(),
      | "failStream" | "mutantRestartWithoutLimit" | "mutantFailWithoutQuarantine" => {
        let lane = picked_lane(picks);
        walk.fail(lane);
        if lane == ORDINARY {
          walk.await_the_end_of_the_later_lane();
        }
      },
      | "stopIdle" => {
        assert!(walk.streams.stop_idle(StreamId::Ordinary), "there is nothing to stop");
        walk.await_the_end_of_the_later_lane();
      },
      | "stopQuarantined" | "mutantQuarantineOnStop" => {
        walk.streams.stop_quarantined();
        walk.await_the_end_of_the_later_lane();
      },
      | "remove" => walk.streams.remove(),
      | "beginShutdown" | "mutantSetupShutdownInRestart" | "mutantSetupShutdownWhenLazy" => {
        assert!(walk.switch.begin_shutdown(), "the shutdown begins twice");
      },
      | "abortStreams" => walk.abort(),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    self.walk.observer()()
  }

  /// The ends of the streams arrive on other threads.
  fn watch(&self) -> Option<Watch> {
    Some(Watch::new(self.walk.observer(), patience()))
  }
}

/// The walks of a replay, and of the replay of a mutant.
const WALKS: usize = 100;
const BROKEN_WALKS: usize = 20;

fn config(step: &str, walks: usize) -> Config<RunConfig> {
  Config {
    test_name: format!("outbound_streams {step}"),
    gen_config: RunConfig {
      spec: "../kernel/specs/boundary/outbound_streams_boundary.qnt".into(),
      main: None,
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(walks),
      max_steps: Some(20),
      seed: "0x2802".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn outbound_streams_match_quint_spec() {
  let expected: BTreeSet<String> = [
    "abortStreams",
    "associate",
    "beginShutdown",
    "broadcast",
    "failStream",
    "finishAssociate",
    "finishRestart",
    "init",
    "offer",
    "offerLater",
    "remove",
    "stopIdle",
    "stopQuarantined",
  ]
  .map(str::to_owned)
  .into();
  let (driver, log) = drive("step", Harness::new());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "outbound_streams_boundary/step")
  } else {
    run_test(driver, config("step", WALKS))
  };
  assert_eq!(log.assert_followed(outcome), expected);
}

/// Each row breaks one rule. Every walk of it that parts from the code must do so at the action that breaks the
/// rule, and only on what the rule governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn outbound_streams_reject_each_mutant() {
  let runs: &[&str] = &["state.control.delivered", "state.ordinary.delivered", "state.dropped"];
  let restarts: &[&str] =
    &["state.control.starts", "state.control.refused", "state.ordinary.starts", "state.ordinary.refused"];
  let later: &[&str] = &["state.ordinary.starts", "state.later.refused"];
  let rows: [(&str, &str, &[&str]); 8] = [
    ("mutantStepStartTwice", "mutantStartTwice", &["state.control.starts"]),
    ("mutantStepRunAfterShutdown", "mutantRunAfterShutdown", runs),
    ("mutantStepRestartAfterShutdown", "mutantRestartAfterShutdown", restarts),
    ("mutantStepRestartWithoutLimit", "mutantRestartWithoutLimit", &["state.ordinary.restarts", "state.terminations"]),
    ("mutantStepFailWithoutQuarantine", "mutantFailWithoutQuarantine", &["state.quarantines"]),
    ("mutantStepQuarantineOnStop", "mutantQuarantineOnStop", &["state.quarantines"]),
    ("mutantStepHintLazyStream", "mutantHintLazyStream", &["state.hinted"]),
    ("mutantStepRestartByLater", "mutantRestartByLater", later),
  ];
  for (step, action, governed) in rows {
    let (driver, log) = drive_broken_watched(step, Harness::new(), action, governed);
    let entry_id = format!("outbound_streams_boundary/{step}");
    let outcome =
      if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(step, BROKEN_WALKS)) };
    log.assert_rejected(outcome, BROKEN_WALKS, &[action], governed);
  }
}
