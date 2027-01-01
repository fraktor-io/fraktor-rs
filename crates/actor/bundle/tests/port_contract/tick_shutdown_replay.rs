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

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::future::{poll_fn, Future};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::task::Poll;
use std::thread;
use std::time::Duration;

use fraktor_actor_adaptor_tokio::TokioTickDriver;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_port::scheduler::{SchedulerCloseError, SchedulerTick, TickOutcome};
use serde::Deserialize;
use tokio::runtime::Builder;
use tokio::sync::oneshot;

use super::drive_cancellation::{spawn_driven_system, CallbackProbe, ObservedBoundary, DRIVER_TIMEOUT};

use tokio::time::sleep;
use tokio::time::timeout;
const LONG_SLEEP: Duration = Duration::from_secs(3600);

struct Wheel {
  started: Mutex<Option<oneshot::Sender<()>>>,
  release: Mutex<Option<mpsc::Receiver<()>>>,
  busy: AtomicBool,
  closed: AtomicBool,
  steps: AtomicUsize,
}

impl SchedulerTick for Wheel {
  fn next_tick(&self) -> TickOutcome {
    self.steps.fetch_add(1, Ordering::AcqRel);
    self.busy.store(true, Ordering::Release);
    let started = self.started.lock().unwrap().take().expect("one step starts");
    let release = self.release.lock().unwrap().take().expect("one step waits for release");
    match started.send(()) {
      | Ok(()) | Err(_) => {},
    }
    release
      .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
      .expect("the replay releases the step");
    self.busy.store(false, Ordering::Release);
    TickOutcome::Sleep(LONG_SLEEP)
  }

  fn close(&self) -> Result<(), SchedulerCloseError> {
    self.closed.store(true, Ordering::Release);
    Ok(())
  }

  fn is_closed(&self) -> bool {
    self.closed.load(Ordering::Acquire)
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
  phase: String,
  returned: bool,
  callback_on_worker: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  s: State,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  shutdown_during_step_test: Vec<Row>,
  shutdown_during_sleep_test: Vec<Row>,
  shutdown_before_step_test: Vec<Row>,
  returns_before_join_test: Vec<Row>,
  loses_wake_test: Vec<Row>,
  abort_idle_drive_test: Vec<Row>,
  inline_drop_blocks_reply_test: Vec<Row>,
}

fn trace(name: &str) -> Vec<Row> {
  let traces: Traces =
    itf::from_str(include_str!("../tokio_tick_shutdown_traces.json")).expect("the Quint fixture decodes");
  match name {
    | "shutdownDuringStepTest" => traces.shutdown_during_step_test,
    | "shutdownDuringSleepTest" => traces.shutdown_during_sleep_test,
    | "shutdownBeforeStepTest" => traces.shutdown_before_step_test,
    | "returnsBeforeJoinTest" => traces.returns_before_join_test,
    | "losesWakeTest" => traces.loses_wake_test,
    | "abortIdleDriveTest" => traces.abort_idle_drive_test,
    | "inlineDropBlocksReplyTest" => traces.inline_drop_blocks_reply_test,
    | _ => panic!("unknown Quint run {name}"),
  }
}

fn replay(name: &str) -> Option<&'static str> {
  let runtime = Builder::new_current_thread().enable_time().start_paused(true).build().unwrap();
  let (started, mut entered) = oneshot::channel();
  let (release, permit) = mpsc::channel();
  let wheel = Arc::new(Wheel {
    started: Mutex::new(Some(started)),
    release: Mutex::new(Some(permit)),
    busy: AtomicBool::new(false),
    closed: AtomicBool::new(false),
    steps: AtomicUsize::new(0),
  });
  let driver = TokioTickDriver::start(runtime.handle(), Arc::clone(&wheel));
  let mut release = Some(release);

  runtime.block_on(async {
    let mut joining = pin!(driver.shutdown());
    let mut disagreement = None;
    for row in trace(name) {
      match row.action.as_str() {
        | "init" | "initReturnEarly" | "initLoseWake" => {},
        | "beginStep" => (&mut entered).await.expect("the offered step starts"),
        | "requestShutdown" => {
          if name == "returnsBeforeJoinTest" {
            driver.close();
          } else if name == "losesWakeTest" {
            wheel.close().expect("the wheel never times out");
            sleep(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).await;
            assert!(Arc::strong_count(&wheel) > 2, "the task still holds the wheel without the wake");
            disagreement = Some("requestShutdown");
          } else {
            assert!(poll_fn(|context| Poll::Ready(joining.as_mut().poll(context))).await.is_pending());
          }
        },
        | "stepSleeps" => {
          release.take().expect("the step is waiting").send(()).expect("the step can finish");
          sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(2))).await;
          assert!(!wheel.busy.load(Ordering::Acquire));
        },
        | "stopReady" | "wakeSleeper" => {
          timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(1)), joining.as_mut())
            .await
            .unwrap_or_else(|_| panic!("{}: the driver must finish before the wheel's timer", row.action))
            .expect("the driver joins");
          if row.action == "stopReady" {
            assert_eq!(wheel.steps.load(Ordering::Acquire), 0);
          }
        },
        | "returnShutdown" => {
          assert!(row.s.returned);
          let busy = wheel.busy.load(Ordering::Acquire);
          assert_eq!(busy, row.s.phase == "InStep", "returnShutdown observes the in-flight step");
          if busy {
            disagreement = Some("returnShutdown");
          }
        },
        | action => panic!("unmapped Quint action {action}"),
      }
    }
    if let Some(release) = release {
      if wheel.busy.load(Ordering::Acquire) {
        release.send(()).expect("the control's step is waiting");
      }
    }
    driver.shutdown().await.expect("the driver has stopped");
    disagreement
  })
}

fn replay_idle_abort(name: &str) -> Option<(String, bool)> {
  let runtime = Builder::new_current_thread().enable_time().build().unwrap();
  let worker = thread::current().id();
  let boundary = Arc::new(ObservedBoundary::new());
  let system = ActorSystem::new("AbortReplay", boundary.clone());
  let CallbackProbe { mut started, reply, mut outcome } = CallbackProbe::register(&system);
  let driver = spawn_driven_system(&runtime, system, boundary.clone());
  let mut reply = Some(reply);

  runtime.block_on(async {
    timeout(DRIVER_TIMEOUT, async {
      let mut disagreement = None;
      for row in trace(name) {
        match row.action.as_str() {
          | "init" => {},
          | "actorDriveIdles" => boundary.wait_until_idle().await,
          | "cancelIdleDrive" => driver.abort(),
          | "handOffTermination" | "dropBugTerminatesInline" => {
            let on_worker = (&mut started).await.unwrap() == worker;
            if row.s.callback_on_worker != on_worker {
              drop(reply.take());
              assert!((&mut outcome).await.unwrap().is_err());
              disagreement = Some((row.action, on_worker));
              break;
            }
          },
          | "awaitReply" => {
            let waiting = matches!(outcome.try_recv(), Err(oneshot::error::TryRecvError::Empty));
            assert!(waiting, "the callback waits for the reply");
          },
          | "replyToCallback" => {
            let reply = reply.take().unwrap();
            tokio::spawn(async move { reply.send(()).unwrap() }).await.unwrap();
          },
          | "finishCallback" => assert_eq!((&mut outcome).await.unwrap(), Ok(())),
          | action => panic!("unmapped Quint action {action}"),
        }
      }
      assert!(matches!(driver.await, Err(error) if error.is_cancelled()));
      disagreement
    })
    .await
    .expect("the cancellation trace finishes")
  })
}

#[test]
fn shutdown_quint_runs_replay_on_the_tokio_driver() {
  for name in ["shutdownDuringStepTest", "shutdownDuringSleepTest", "shutdownBeforeStepTest"] {
    assert_eq!(replay(name), None, "{name}");
  }
  assert_eq!(replay_idle_abort("abortIdleDriveTest"), None);
}

#[test]
fn shutdown_quint_controls_fail_at_the_expected_actions() {
  assert_eq!(replay("returnsBeforeJoinTest"), Some("returnShutdown"));
  assert_eq!(replay("losesWakeTest"), Some("requestShutdown"));
  assert_eq!(replay_idle_abort("inlineDropBlocksReplyTest"), Some(("dropBugTerminatesInline".to_owned(), false)),);
}
