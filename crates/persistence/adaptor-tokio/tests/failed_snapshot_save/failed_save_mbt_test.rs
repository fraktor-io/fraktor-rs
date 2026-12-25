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

//! Replays `persistence_failed_snapshot_save.qnt` over the real `TokioTaskSupervisor`: every run on Tokio's paused
//! clock, and the runs without a time limit also on a runtime with several threads, which nobody drives by hand.

use std::{
  collections::{BTreeMap, BTreeSet},
  time::Duration,
};

use fraktor_persistence_adaptor_tokio::{
  driver::{TokioDriver, TokioDriverError},
  supervisor::{TokioPersistenceResponse, TokioTaskReply, TokioTaskSupervisor},
  TokioPluginRegistry,
};
use fraktor_persistence_testkit::dilated;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};
use tokio::{
  runtime::{Builder, Runtime},
  select,
  task::yield_now,
  time::{advance, timeout},
};

use crate::{
  answering_store::{AnsweringStore, SaveEnd},
  failed_save_test::{load, save, settle},
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
};

const SPEC: &str = "specs/interface/persistence_failed_snapshot_save_contract.qnt";
const TICK: Duration = Duration::from_secs(10);
/// How long the threads get for one step. No outcome is decided by it.
const HUNG: Duration = Duration::from_secs(10);
const IDS: [&str; 3] = ["a", "b", "c"];

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Observation {
  deleting: BTreeMap<u64, u64>,
  deletions: BTreeMap<u64, u64>,
  kept: BTreeSet<String>,
  loaded: String,
  replies: BTreeMap<String, String>,
}

struct Saves {
  runtime: Runtime,
  store: AnsweringStore,
  supervisor: TokioTaskSupervisor<TokioPluginRegistry>,
  requests: BTreeMap<u64, &'static str>,
  replies: BTreeMap<&'static str, &'static str>,
  loaded: &'static str,
  /// Whether the runtime has threads of its own.
  has_threads: bool,
}

/// The timestamp of the snapshot of the save `id`. The saves of the model start in the order of their IDs.
fn timestamp(id: &str) -> u64 {
  (1..).zip(IDS).find_map(|(timestamp, known)| (known == id).then_some(timestamp)).expect("a known ID")
}

fn id(timestamp: u64) -> &'static str {
  IDS.into_iter().find(|id| self::timestamp(id) == timestamp).expect("a known snapshot")
}

impl Saves {
  fn on_paused_clock(deletions_fail: bool) -> Self {
    let runtime = Builder::new_current_thread().enable_time().start_paused(true).build();
    Self::new(runtime.expect("runtime"), false, deletions_fail)
  }

  fn on_threads(deletions_fail: bool) -> Self {
    let runtime = Builder::new_multi_thread().worker_threads(2).enable_time().build();
    Self::new(runtime.expect("runtime"), true, deletions_fail)
  }

  fn new(runtime: Runtime, has_threads: bool, deletions_fail: bool) -> Self {
    let store = if deletions_fail { AnsweringStore::with_failing_deletions() } else { AnsweringStore::default() };
    store.hold_deletions();
    Self {
      runtime,
      has_threads,
      supervisor: TokioTaskSupervisor::new(store.registry(), TokioDriver::new()),
      store,
      requests: BTreeMap::new(),
      replies: BTreeMap::new(),
      loaded: "none",
    }
  }

  /// Runs every task to its next wait, and takes the replies.
  fn settle(&mut self) {
    let Self { runtime, supervisor, .. } = self;
    let received = runtime.block_on(async {
      settle().await;
      let mut received = Vec::new();
      loop {
        select! {
          biased;
          reply = supervisor.recv_reply() => received.push(reply.expect("the supervisor keeps its sender")),
          () = yield_now() => break received,
        }
      }
    });
    received.into_iter().for_each(|reply| self.note(reply));
  }

  fn note(&mut self, reply: TokioTaskReply) {
    let id = self.requests.remove(&reply.request_id).expect("one reply for each save");
    let end = match reply.outcome {
      | Ok(TokioPersistenceResponse::SaveSnapshot(Ok(()))) => "saved",
      | Ok(TokioPersistenceResponse::SaveSnapshot(Err(_))) | Err(TokioDriverError::Panicked) => "failed",
      | Err(TokioDriverError::TimedOut) => "timedOut",
      | Err(TokioDriverError::Cancelled) => "cancelled",
      | other => panic!("unexpected end {other:?}"),
    };
    self.replies.insert(id, end);
  }

  /// Waits until the threads have done what `action` starts: the store has the save, the caller has the reply, or the
  /// deletion has ended.
  fn await_threads(&mut self, action: &str, ended_deletions: usize) {
    let Self { runtime, supervisor, store, requests, .. } = self;
    let reply = runtime.block_on(async {
      let done = async {
        match action {
          | "Save" => {
            let saves: Vec<_> = requests.values().map(|id| timestamp(id)).collect();
            while !saves.iter().all(|save| store.has_open_save(*save)) {
              yield_now().await;
            }
            None
          },
          | "Answer" => supervisor.recv_reply().await,
          | "EndDeletion" => {
            while store.ended_deletions().len() == ended_deletions {
              yield_now().await;
            }
            None
          },
          | _ => None,
        }
      };
      timeout(dilated(HUNG), done).await.unwrap_or_else(|_| panic!("the threads do not finish {action}"))
    });
    if let Some(reply) = reply {
      self.note(reply);
    }
  }
}

impl ReplayDriver for Saves {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let ended_deletions = self.store.ended_deletions().len();
    match step.action_taken() {
      | "Init" => {
        let restart = if self.has_threads { Self::on_threads } else { Self::on_paused_clock };
        *self = restart(pick(step, "deletionsFail"));
      },
      | "Save" => {
        let timestamp = timestamp(&pick::<String>(step, "id"));
        let _entered = self.runtime.enter();
        let (_, request_id) = self.supervisor.spawn_request(save(pick(step, "seq"), timestamp));
        self.requests.insert(request_id, id(timestamp));
      },
      | "Answer" => {
        let end = match pick::<String>(step, "result").as_str() {
          | "saved" => SaveEnd::Saved,
          | "failed" => SaveEnd::Failed,
          | "failedButStored" => SaveEnd::FailedButStored,
          | "panicked" => SaveEnd::Panicked,
          | other => panic!("unknown result {other}"),
        };
        self.store.answer(timestamp(&pick::<String>(step, "id")), end);
      },
      | "Cancel" => {
        let id = pick::<String>(step, "id");
        let (request_id, _) = self.requests.iter().find(|(_, open)| **open == id).expect("an open save");
        assert!(self.supervisor.cancel(*request_id));
      },
      | "EndDeletion" => self.store.answer_deletion(pick(step, "seq")),
      | "Tick" => self.runtime.block_on(advance(TICK)),
      | "Load" => self.loaded = self.runtime.block_on(load(&mut self.supervisor)).map_or("none", id),
      | other => panic!("unknown action {other}"),
    }
    if self.has_threads {
      self.await_threads(step.action_taken(), ended_deletions);
    } else {
      self.settle();
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let (received, ended) = (self.store.deletions(), self.store.ended_deletions());
    let count = |deletions: &[u64], seq| deletions.iter().filter(|deleted| **deleted == seq).map(|_| 1).sum::<u64>();
    Ok(Observation {
      deleting: [1, 2].map(|seq| (seq, count(&received, seq) - count(&ended, seq))).into(),
      deletions: [1, 2].map(|seq| (seq, count(&received, seq))).into(),
      kept: self.store.timestamps().into_iter().map(|timestamp| id(timestamp).into()).collect(),
      loaded: self.loaded.into(),
      replies: IDS.map(|id| (id.into(), self.replies.get(id).copied().unwrap_or("none").into())).into(),
    })
  }
}

impl Driver for Saves {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Saves> for Observation {
  fn from_driver(driver: &Saves) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn failed_snapshot_save_replays_all_runs() {
  let runs = [
    ("failedSaveTest", 8),
    ("timedOutSaveTest", 11),
    ("lateSaveBeforeDeletionTest", 8),
    ("cancelledSaveTest", 13),
    ("sameNumberTest", 9),
    ("panickedSaveTest", 3),
    ("silentSaveTest", 4),
    ("failureAfterCancelTest", 4),
    ("failedDeletionTest", 5),
  ];
  replay_mbt(SPEC, &runs, || Saves::on_paused_clock(false));
}

/// The store's mailbox starts the calls and takes in the ends of the saves, and here only the threads run it.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn failed_snapshot_save_replays_on_threads() {
  let runs = [("failedSaveTest", 8), ("sameNumberTest", 9), ("panickedSaveTest", 3), ("failedDeletionTest", 5)];
  replay_mbt(SPEC, &runs, || Saves::on_threads(false));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn failed_snapshot_save_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugFailedSaveKeepsSnapshot",
      run: "panickedSaveTest",
      edits: &[("val isDeleted = not(isLate) and deletes(verdict)", "val isDeleted = false")],
      violates: ("eachFailureDeletesOnce", "answer"),
      diverges: r#"panickedSaveTest step 2 Answer.deleting: expected {"1":0,"2":0}, got {"1":1,"2":0}"#,
    },
    Mutant {
      name: "BugTimedOutSaveKeepsSnapshot",
      run: "silentSaveTest",
      edits: &[("bool = verdict == \"failed\" or verdict == \"timedOut\"", "bool = verdict == \"failed\"")],
      violates: ("eachFailureDeletesOnce", "tick"),
      diverges: r#"silentSaveTest step 3 Tick.deleting: expected {"1":0,"2":0}, got {"1":1,"2":0}"#,
    },
    Mutant {
      name: "BugCancelledSaveIsForgotten",
      run: "failureAfterCancelTest",
      edits: &[(
        "val isDeleted = not(isLate) and deletes(verdict)",
        "val isDeleted = not(isLate) and deletes(verdict) and replies.get(id) == \"none\"",
      )],
      violates: ("eachFailureDeletesOnce", "answer"),
      diverges: r#"failureAfterCancelTest step 3 Answer.deleting: expected {"1":0,"2":0}, got {"1":1,"2":0}"#,
    },
    Mutant {
      name: "BugCancelledSaveHasNoLimit",
      run: "cancelledSaveTest",
      edits: &[("and { id.in(open), verdicts", "and { id.in(open), replies.get(id) == \"none\", verdicts")],
      violates: ("silentSaveEnds", "tick"),
      diverges: r#"cancelledSaveTest step 8 Tick.deleting: expected {"1":0,"2":0}, got {"1":1,"2":0}"#,
    },
    Mutant {
      name: "BugLateFailureDeletesAgain",
      run: "timedOutSaveTest",
      edits: &[(
        "val isDeleted = not(isLate) and deletes(verdict)",
        "val isDeleted = deletes(if (result == \"saved\") \"saved\" else \"failed\")",
      )],
      violates: ("eachFailureDeletesOnce", "answer"),
      diverges: r#"timedOutSaveTest step 9 Answer.deleting: expected {"1":0,"2":1}, got {"1":0,"2":0}"#,
    },
    Mutant {
      name: "BugEverySaveDeletes",
      run: "failedSaveTest",
      edits: &[("val isDeleted = not(isLate) and deletes(verdict)", "val isDeleted = not(isLate)")],
      violates: ("eachFailureDeletesOnce", "answer"),
      diverges: r#"failedSaveTest step 2 Answer.deleting: expected {"1":1,"2":0}, got {"1":0,"2":0}"#,
    },
    Mutant {
      name: "BugOnlyOwnSnapshotIsDeleted",
      run: "sameNumberTest",
      edits: &[(
        "ids.filter(o => seqs.get(o) != seq)",
        "ids.filter(o => seqs.get(o) != seq or verdicts.get(o) == \"saved\")",
      )],
      violates: ("wholeNumberIsDeleted", "endDeletion"),
      diverges: r#"sameNumberTest step 5 EndDeletion.kept: expected ["a"], got []"#,
    },
    Mutant {
      name: "BugDeletionEndsAtOnce",
      run: "failedSaveTest",
      edits: &[(
        "kept' = if (result == \"saved\" or",
        "kept' = if (isDeleted) withoutNumber(kept, seq) else if (result == \"saved\" or",
      )],
      violates: ("runningDeletionKeepsSnapshot", "answer"),
      diverges: r#"failedSaveTest step 4 Answer.kept: expected ["a"], got ["a","b"]"#,
    },
    Mutant {
      name: "BugReplyWaitsForDeletion",
      run: "failedSaveTest",
      edits: &[(
        "if (replies.get(id) == \"none\") replies.set(id, verdict)",
        "if (replies.get(id) == \"none\" and not(isDeleted)) replies.set(id, verdict)",
      )],
      violates: ("replyIsVerdict", "answer"),
      diverges: concat!(
        r#"failedSaveTest step 4 Answer.replies: expected {"a":"saved","b":"none","c":"none"}, "#,
        r#"got {"a":"saved","b":"failed","c":"none"}"#
      ),
    },
    Mutant {
      name: "BugFailedDeletionIsReported",
      run: "failedDeletionTest",
      edits: &[(
        "replies.set(id, verdict) else replies,",
        "replies.set(id, if (isDeleted and deletionsFail) \"deletionFailed\" else verdict) else replies,",
      )],
      violates: ("replyIsVerdict", "answer"),
      diverges: concat!(
        r#"failedDeletionTest step 2 Answer.replies: expected {"a":"deletionFailed","b":"none","c":"none"}, "#,
        r#"got {"a":"failed","b":"none","c":"none"}"#
      ),
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, || Saves::on_paused_clock(false));
}
