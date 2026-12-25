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

//! Replays `persistence_supervised_overlap.qnt` over the real `TokioTaskSupervisor`.

use std::{
  collections::{BTreeMap, BTreeSet},
  sync::mpsc::Sender,
  time::Duration,
};

use fraktor_persistence_adaptor_tokio::{
  driver::{TokioDriver, TokioDriverError},
  supervisor::TokioTaskSupervisor,
  TokioPluginRegistry,
};
use fraktor_persistence_testkit::dilated;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};
use tokio::{
  runtime::{Builder, Handle, Runtime},
  time::timeout,
};

use crate::{
  gated_store::GatedStore,
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant, Threaded},
  overlap_test::request,
};

const SPEC: &str = "specs/interface/persistence_supervised_overlap_contract.qnt";
const KINDS: [&str; 3] = ["write", "replay", "saveSnapshot"];

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Observation {
  finished: BTreeSet<String>,
  /// The place of each call among the calls that the store has received, or 0 before that.
  handed: BTreeMap<String, u64>,
  phases: BTreeMap<String, String>,
  /// The place of each reply to a write among these replies, or 0 before that and when they have no order.
  replied: BTreeMap<String, u64>,
}

struct Call {
  kind: &'static str,
  pid: String,
  request_id: u64,
  ended: bool,
  outcome: Option<&'static str>,
}

impl Call {
  fn phase(&self) -> &'static str {
    match self.outcome {
      | Some(outcome) => outcome,
      | None if self.ended => "held",
      | None => "running",
    }
  }
}

struct Overlap {
  // Dropped first, so that the runtime does not wait for a blocked thread.
  blocked: BTreeMap<String, Sender<()>>,
  /// `None` after the runtime has stopped.
  runtime: Option<Runtime>,
  handle: Handle,
  /// Receives the replies, also after `runtime` has stopped.
  receiver: Runtime,
  store: GatedStore,
  supervisor: TokioTaskSupervisor<TokioPluginRegistry>,
  calls: BTreeMap<String, Call>,
  is_ordered: bool,
  /// The writes in the order of their replies.
  replied: Vec<String>,
}

impl Overlap {
  fn new(is_ordered: bool) -> Self {
    let runtime = Builder::new_multi_thread().worker_threads(3).enable_time().build().expect("runtime");
    let store = GatedStore::default();
    let supervisor =
      TokioTaskSupervisor::new(store.registry(), TokioDriver::new()).with_write_response_global_order(is_ordered);
    Self {
      blocked: BTreeMap::new(),
      handle: runtime.handle().clone(),
      runtime: Some(runtime),
      receiver: Builder::new_current_thread().enable_time().build().expect("runtime"),
      store,
      supervisor,
      calls: BTreeMap::new(),
      is_ordered,
      replied: Vec::new(),
    }
  }

  fn submit(&mut self, id: String, kind: &str, pid: String, blocks: bool) {
    let kind = KINDS.into_iter().find(|known| *known == kind).expect("a known kind");
    if blocks {
      self.blocked.insert(id.clone(), self.store.block_next(kind, &pid));
    }
    let (_, request_id) = {
      let _entered = self.handle.enter();
      self.supervisor.spawn_request(request(kind, &pid))
    };
    self.calls.insert(id, Call { kind, pid, request_id, ended: false, outcome: None });
  }

  /// The IDs of the calls that the store has received, with their ends. The calls of one kind for one
  /// persistence ID arrive in the order of their requests.
  fn received(&self) -> Vec<(String, bool)> {
    let mut seen = Vec::new();
    let received = self.store.received(|call| ((call.kind, call.persistence_id.clone()), call.is_finished));
    let ids = received.into_iter().map(|(key, is_finished)| {
      let nth = seen.iter().filter(|earlier| **earlier == key).count();
      let mut same: Vec<_> = self.calls.iter().filter(|(_, call)| (call.kind, &call.pid) == (key.0, &key.1)).collect();
      same.sort_by_key(|(_, call)| call.request_id);
      seen.push(key);
      (same[nth].0.clone(), is_finished)
    });
    ids.collect()
  }
}

impl ReplayDriver for Overlap {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => *self = Self::new(pick(step, "ordered")),
      | "Submit" => {
        self.submit(pick(step, "id"), &pick::<String>(step, "kind"), pick(step, "pid"), pick(step, "blocks"))
      },
      | "Answer" => {
        let id = pick::<String>(step, "id");
        let call = self.calls.get_mut(&id).expect("a submitted call");
        self.store.answer(call.kind, &call.pid);
        call.ended = true;
      },
      | "Cancel" => {
        let call = self.calls.get_mut(&pick::<String>(step, "id")).expect("a submitted call");
        assert!(self.supervisor.cancel(call.request_id));
        call.ended = true;
      },
      | "Release" => drop(self.blocked.remove(&pick::<String>(step, "id")).expect("a blocked call")),
      | "StopRuntime" => {
        let runtime = self.runtime.take().expect("a running runtime");
        if self.blocked.is_empty() {
          drop(runtime);
        } else {
          runtime.shutdown_background();
        }
      },
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let phase = |id: &str| self.calls.get(id).map_or("none", |call| call.phase());
    let received = self.received();
    let finished = received.iter().filter(|(_, is_finished)| *is_finished).map(|(id, _)| id.clone()).collect();
    let place = |id: &str| (1..).zip(&received).find(|(_, (other, _))| other == id).map_or(0, |(place, _)| place);
    let reply = |id: &str| (1..).zip(&self.replied).find(|(_, other)| *other == id).map_or(0, |(place, _)| place);
    let ids = ["a", "b", "c"];
    Ok(Observation {
      finished,
      handed: ids.map(|id| (id.into(), place(id))).into(),
      phases: ids.map(|id| (id.into(), phase(id).into())).into(),
      replied: ids.map(|id| (id.into(), reply(id))).into(),
    })
  }
}

impl Driver for Overlap {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl Threaded for Overlap {
  /// Takes a reply, if one arrives within a millisecond.
  fn observe(&mut self) {
    let Self { receiver, supervisor, calls, .. } = self;
    let reply = receiver.block_on(async { timeout(dilated(Duration::from_millis(1)), supervisor.recv_reply()).await });
    let Ok(reply) = reply else { return };
    let reply = reply.expect("the supervisor keeps its sender");
    let (id, call) = calls.iter_mut().find(|(_, call)| call.request_id == reply.request_id).expect("a submitted call");
    assert_eq!(call.outcome, None, "one reply for each call");
    call.outcome = Some(match reply.outcome {
      | Ok(_) => "answered",
      | Err(TokioDriverError::Cancelled) => "cancelled",
      | Err(TokioDriverError::RuntimeStopped) => "stopped",
      | Err(other) => panic!("unexpected end {other}"),
    });
    if self.is_ordered && call.kind == "write" {
      self.replied.push(id.clone());
    }
  }

  /// Whether a reply is held, a call is behind a blocked one, or the runtime has stopped.
  fn has_to_wait(&self) -> bool {
    self.runtime.is_none()
      || self.received().len() < self.calls.len()
      || self.calls.values().any(|call| call.phase() == "held")
  }
}

impl State<Overlap> for Observation {
  fn from_driver(driver: &Overlap) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn supervised_overlap_replays_all_runs() {
  let runs = [
    ("orderedRepliesTest", 5),
    ("unorderedRepliesTest", 5),
    ("differentPluginsTest", 7),
    ("cancelTest", 8),
    ("blockedWriteTest", 9),
    ("blockedOneAfterAnotherTest", 7),
    ("answeredBesideBlockedTest", 7),
    ("endOfASaveBehindABlockedOneTest", 7),
    ("endOfASaveBehindTwoBlockedOnesTest", 8),
    ("cancelledSaveBehindABlockedOneTest", 6),
    ("stoppedRuntimeTest", 5),
    ("stoppedRuntimeWithHeldReplyTest", 7),
  ];
  replay_mbt(SPEC, &runs, || Overlap::new(true));
}

/// The real store has the calls that a mutant holds back without a blocked plugin, so the run can still answer them.
const ANSWER_ANY: (&str, &str) = ("handed.get(id) > 0,", "handed.get(id) > 0 or (isPending(id) and blocked == Set()),");

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn supervised_overlap_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugOneWriteAtATime",
      run: "orderedRepliesTest",
      edits: &[
        (
          "val isBehind = some(o => isPending(o) and samePlugin(o, kind))",
          "val isBehind = some(o => isSubmitted(o) and not(o.in(finished)) and samePlugin(o, kind))",
        ),
        ANSWER_ANY,
      ],
      violates: ("onlyBlockedPluginsDelay", "submit"),
      diverges: concat!(
        r#"orderedRepliesTest step 2 Submit.handed: expected {"a":1,"b":0,"c":0}, "#,
        r#"got {"a":1,"b":2,"c":0}"#
      ),
    },
    Mutant {
      name: "BugCancelStopsTheCall",
      run: "cancelTest",
      edits: &[(
        "finished' = finished.union(Set(id))",
        "finished' = if (id.in(cancels)) finished else finished.union(Set(id))",
      )],
      violates: ("answeredCallsFinish", "answer"),
      diverges: concat!(r#"cancelTest step 4 Answer.finished: expected [], "#, r#"got ["a"]"#),
    },
    Mutant {
      name: "BugLateResultIsDelivered",
      run: "cancelTest",
      edits: &[("if (outcomes.get(id) == \"running\") \"answered\" else outcomes.get(id)", "\"answered\"")],
      violates: ("cancelledCallsStayCancelled", "answer"),
      diverges: concat!(
        r#"cancelTest step 4 Answer.phases: expected {"a":"answered","b":"running","c":"none"}, "#,
        r#"got {"a":"cancelled","b":"running","c":"none"}"#
      ),
    },
    Mutant {
      name: "BugReplyOvertakesEarlierWrite",
      run: "orderedRepliesTest",
      edits: &[(
        "if (isOrdered and isEnded(ends.get(id)) and waitsForWrite(kindOf, ends, id)) \"held\"",
        "if (false) \"held\"",
      )],
      violates: ("repliesKeepOrder", "cancel"),
      diverges: concat!(
        r#"orderedRepliesTest step 3 Answer.phases: expected {"a":"running","b":"answered","c":"none"}, "#,
        r#"got {"a":"running","b":"held","c":"none"}"#
      ),
    },
    Mutant {
      name: "BugOrderIgnoresSetting",
      run: "unorderedRepliesTest",
      edits: &[(
        "if (isOrdered and isEnded(ends.get(id)) and waitsForWrite(kindOf, ends, id)) \"held\"",
        "if (isEnded(ends.get(id)) and waitsForWrite(kindOf, ends, id)) \"held\"",
      )],
      violates: ("repliesAreHeldForAReason", "cancel"),
      diverges: concat!(
        r#"unorderedRepliesTest step 3 Answer.phases: expected {"a":"running","b":"held","c":"none"}, "#,
        r#"got {"a":"running","b":"answered","c":"none"}"#
      ),
    },
    Mutant {
      name: "BugEveryReplyWaitsForWrites",
      run: "differentPluginsTest",
      edits: &[(
        "if (isOrdered and isEnded(ends.get(id)) and waitsForWrite(kindOf, ends, id)) \"held\"",
        "if (isOrdered and isEnded(ends.get(id)) and some(o => isRunningWrite(kindOf, ends, o))) \"held\"",
      )],
      violates: ("repliesAreHeldForAReason", "submit"),
      diverges: concat!(
        r#"differentPluginsTest step 4 Answer.phases: expected {"a":"running","b":"running","c":"held"}, "#,
        r#"got {"a":"running","b":"running","c":"answered"}"#
      ),
    },
    Mutant {
      name: "BugReplayOvertakesBlockedWrite",
      run: "blockedWriteTest",
      edits: &[("val isBehind = some(o => isPending(o) and samePlugin(o, kind))", "val isBehind = false")],
      violates: ("storeKeepsRequestOrder", "submit"),
      diverges: concat!(
        r#"blockedWriteTest step 3 Submit.handed: expected {"a":0,"b":1,"c":0}, "#,
        r#"got {"a":0,"b":0,"c":0}"#
      ),
    },
    Mutant {
      name: "BugReplyWaitsForBlockedPoll",
      run: "blockedWriteTest",
      edits: &[(
        "outcomes.set(id, \"cancelled\")",
        "outcomes.set(id, if (id.in(blocked)) \"running\" else \"cancelled\")",
      )],
      violates: ("cancelledCallsStayCancelled", "cancel"),
      diverges: concat!(
        r#"blockedWriteTest step 2 Cancel.phases: expected {"a":"running","b":"none","c":"none"}, "#,
        r#"got {"a":"cancelled","b":"none","c":"none"}"#
      ),
    },
    Mutant {
      name: "BugBlockedJournalStopsSnapshots",
      run: "blockedWriteTest",
      edits: &[
        ("val isBehind = some(o => isPending(o) and samePlugin(o, kind))", "val isBehind = some(isPending)"),
        ANSWER_ANY,
      ],
      violates: ("onlyBlockedPluginsDelay", "submit"),
      diverges: concat!(
        r#"blockedWriteTest step 4 Submit.handed: expected {"a":0,"b":0,"c":0}, "#,
        r#"got {"a":0,"b":0,"c":1}"#
      ),
    },
    Mutant {
      name: "BugBlockedCallStopsEarlierCalls",
      run: "answeredBesideBlockedTest",
      edits: &[(
        "finished' = finished.union(Set(id))",
        "finished' = if (some(o => o.in(blocked) and samePlugin(o, kinds.get(id)))) finished else finished.union(Set(id))",
      )],
      violates: ("answeredCallsFinish", "answer"),
      diverges: r#"answeredBesideBlockedTest step 6 Answer.finished: expected [], got ["b"]"#,
    },
    Mutant {
      name: "BugEndOfASaveOvertakesABlockedOne",
      run: "endOfASaveBehindABlockedOneTest",
      edits: &[("if (before != Set()) outcomes else", "if (false) outcomes else")],
      violates: ("saveEndsKeepTheirPlace", "answer"),
      diverges: concat!(
        r#"endOfASaveBehindABlockedOneTest step 3 Answer.phases: expected {"a":"answered","b":"running","c":"none"}, "#,
        r#"got {"a":"held","b":"running","c":"none"}"#
      ),
    },
    Mutant {
      name: "BugStoppedRuntimeSendsNoReply",
      run: "stoppedRuntimeTest",
      edits: &[("mapIds(id => if (outcomes.get(id) == \"running\") \"stopped\" else outcomes.get(id))", "outcomes")],
      violates: ("stoppedRuntimeLeavesNoOpenCall", "stopRuntime"),
      diverges: concat!(
        r#"stoppedRuntimeTest step 3 StopRuntime.phases: expected {"a":"running","b":"running","c":"none"}, "#,
        r#"got {"a":"stopped","b":"stopped","c":"none"}"#
      ),
    },
    Mutant {
      name: "BugStoppedRuntimeForgetsWaitingCalls",
      run: "stoppedRuntimeWithHeldReplyTest",
      edits: &[(
        "if (outcomes.get(id) == \"running\") \"stopped\"",
        "if (outcomes.get(id) == \"running\" and handed.get(id) > 0) \"stopped\"",
      )],
      violates: ("stoppedRuntimeLeavesNoOpenCall", "stopRuntime"),
      diverges: concat!(
        r#"stoppedRuntimeWithHeldReplyTest step 5 StopRuntime.phases: expected {"a":"running","b":"held","c":"running"}, "#,
        r#"got {"a":"stopped","b":"cancelled","c":"stopped"}"#
      ),
    },
    Mutant {
      name: "BugStoppedRuntimeMixesTheReplies",
      run: "stoppedRuntimeWithHeldReplyTest",
      edits: &[(
        "isEarlier(o, id) and kindOf.get(o) == \"write\")",
        "isEarlier(id, o) and kindOf.get(o) == \"write\")",
      )],
      violates: ("repliesKeepOrder", "submit"),
      diverges: concat!(
        r#"stoppedRuntimeWithHeldReplyTest step 5 StopRuntime.replied: expected {"a":2,"b":1,"c":0}, "#,
        r#"got {"a":1,"b":2,"c":0}"#
      ),
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, || Overlap::new(true));
}
