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

//! Replays the supervision checkpoints of `../kernel/specs/interface/supervisor_failure_suspend_contract.qnt`.

use core::sync::atomic::Ordering;
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_testkit::test_kit::{ReceiveWhile, TestKit};
use serde::Deserialize;

use crate::{SuspendedHierarchy, SUSPEND_TIMEOUT};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  FailBoss,
  BeginDecision,
  SuspendMiddle,
  SuspendWorker,
  PingWhileSuspended,
  ReleaseDecision,
  ResumeBoss,
  ResumeMiddle,
  ResumeWorker,
  DeliverPong,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Decision {
  Idle,
  Notified,
  Pending,
  Released,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
  decision: Decision,
  boss_suspended: bool,
  middle_suspended: bool,
  worker_suspended: bool,
  pong: bool,
}

#[derive(Deserialize)]
struct Step {
  action: Action,
  s: State,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  decider_starts_during_suspend_test: Option<Vec<Step>>,
  descendants_suspend_before_decision_test: Vec<Step>,
}

#[derive(Debug, PartialEq, Eq)]
struct PongMismatch {
  action: Action,
  expected: bool,
  observed: bool,
}

fn await_suspension(kit: &mut TestKit, actor: &ActorRef, suspended: bool) {
  kit.await_cond(|| actor.is_mailbox_suspended() == suspended, SUSPEND_TIMEOUT);
}

fn compare_reply(kit: &mut TestKit, worker: &ActorRef, step: &Step, max: Duration) -> Result<(), PongMismatch> {
  let replies = kit.receive_while(ReceiveWhile::new().max(max).messages(1), |message| Some(message.clone()));
  if let Some(reply) = replies.first() {
    assert!(reply == "pong", "unexpected reply: {reply:?}");
    assert_eq!(kit.last_message().expect("last reply").sender(), worker);
  }
  let observed = !replies.is_empty();
  if observed == step.s.pong {
    Ok(())
  } else {
    Err(PongMismatch { action: step.action, expected: step.s.pong, observed })
  }
}

fn replay(steps: &[Step]) -> Result<(), PongMismatch> {
  assert!(!steps.is_empty(), "Quint trace is empty");
  let mut hierarchy = SuspendedHierarchy::new();
  let kit = &mut hierarchy.kit;
  let sender = kit.test_actor();
  for step in steps {
    let expected = &step.s;
    match step.action {
      | Action::Init => {
        assert_eq!(hierarchy.boss.is_mailbox_suspended(), expected.boss_suspended);
        assert_eq!(hierarchy.middle.is_mailbox_suspended(), expected.middle_suspended);
        assert_eq!(hierarchy.worker.is_mailbox_suspended(), expected.worker_suspended);
        assert_eq!(hierarchy.decision_pending.load(Ordering::Acquire), expected.decision == Decision::Pending);
      },
      | Action::FailBoss => {
        hierarchy.boss.tell("fail", sender.clone());
        await_suspension(kit, &hierarchy.boss, expected.boss_suspended);
      },
      | Action::BeginDecision | Action::ReleaseDecision => {
        if step.action == Action::ReleaseDecision {
          hierarchy.resume.send(()).expect("release the supervisor's decision");
        }
        kit.await_cond(
          || hierarchy.decision_pending.load(Ordering::Acquire) == (expected.decision == Decision::Pending),
          SUSPEND_TIMEOUT,
        );
      },
      | Action::ResumeBoss => await_suspension(kit, &hierarchy.boss, expected.boss_suspended),
      | Action::SuspendMiddle | Action::ResumeMiddle => {
        await_suspension(kit, &hierarchy.middle, expected.middle_suspended);
      },
      | Action::SuspendWorker | Action::ResumeWorker => {
        await_suspension(kit, &hierarchy.worker, expected.worker_suspended);
      },
      | Action::PingWhileSuspended => {
        hierarchy.worker.tell("ping", sender.clone());
        compare_reply(kit, &hierarchy.worker, step, Duration::from_millis(100))?;
        assert_eq!(hierarchy.worker.is_mailbox_suspended(), expected.worker_suspended);
        assert_eq!(hierarchy.decision_pending.load(Ordering::Acquire), expected.decision == Decision::Pending);
      },
      | Action::DeliverPong => compare_reply(kit, &hierarchy.worker, step, SUSPEND_TIMEOUT)?,
    }
  }
  drop(hierarchy.resume);
  hierarchy.kit.shutdown();
  Ok(())
}

#[test]
fn supervisor_failure_suspend_replays_the_quint_runs() {
  let traces: Traces = itf::from_str(include_str!("../supervisor_failure_suspend_traces.json")).expect("Quint traces");
  let full = traces.decider_starts_during_suspend_test.expect("deciderStartsDuringSuspendTest");
  assert_eq!(replay(&full), Ok(()), "deciderStartsDuringSuspendTest");
  assert_eq!(replay(&traces.descendants_suspend_before_decision_test), Ok(()), "descendantsSuspendBeforeDecisionTest");
}

#[test]
fn supervisor_failure_suspend_rejects_reply_while_suspended() {
  let mutant: Traces =
    itf::from_str(include_str!("../supervisor_failure_suspend_processes_while_suspended_traces.json"))
      .expect("Quint mutant trace");
  assert_eq!(
    replay(&mutant.descendants_suspend_before_decision_test),
    Err(PongMismatch { action: Action::PingWhileSuspended, expected: true, observed: false })
  );
}
