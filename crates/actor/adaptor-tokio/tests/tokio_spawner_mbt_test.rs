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

//! Model-based tests for [`TokioSpawner`] replaying `tokio_spawner.qnt`
//! on a real multi-threaded Tokio runtime.

use core::time::Duration;
use std::env;
use std::{
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc,
  },
  thread::{self, ThreadId},
};

use fraktor_actor_adaptor_tokio::TokioSpawner;
use fraktor_actor_port::TaskSpawner;
use serde::Deserialize;
use tokio::{
  runtime::{Builder, Handle},
  sync::oneshot,
  task::JoinHandle,
};

use tokio::time::timeout;
const STEP_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
  async_task: String,
  blocking_task: String,
  blocking_on_worker: bool,
  dropper: String,
  dropper_returned: bool,
  drop_on_worker: bool,
  drop_has_runtime_context: bool,
  worker_task_replied: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  s: State,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  spawn_and_blocking_off_worker_test: Vec<Row>,
  spawn_cancel_and_panic_test: Vec<Row>,
  spawn_panic_test: Vec<Row>,
  detached_dropper_completes_off_worker_with_context_test: Vec<Row>,
  drop_inline_on_worker_control_test: Vec<Row>,
  drop_without_handle_enter_control_test: Vec<Row>,
  blocking_on_worker_control_test: Vec<Row>,
}

fn trace(name: &str) -> Vec<Row> {
  let traces: Traces = itf::from_str(include_str!("tokio_spawner_traces.json")).expect("the Quint fixture decodes");
  match name {
    | "spawnAndBlockingOffWorkerTest" => traces.spawn_and_blocking_off_worker_test,
    | "spawnCancelAndPanicTest" => traces.spawn_cancel_and_panic_test,
    | "spawnPanicTest" => traces.spawn_panic_test,
    | "detachedDropperCompletesOffWorkerWithContextTest" => {
      traces.detached_dropper_completes_off_worker_with_context_test
    },
    | "dropInlineOnWorkerControlTest" => traces.drop_inline_on_worker_control_test,
    | "dropWithoutHandleEnterControlTest" => traces.drop_without_handle_enter_control_test,
    | "blockingOnWorkerControlTest" => traces.blocking_on_worker_control_test,
    | _ => panic!("unknown Quint run {name}"),
  }
}

enum AsyncCommand {
  FinishOk,
  Panic,
}

struct DropProbe {
  caller_thread: ThreadId,
  entered: Option<oneshot::Sender<(bool, bool)>>,
  reply: Option<mpsc::Receiver<()>>,
  completed: Option<oneshot::Sender<()>>,
}

impl Drop for DropProbe {
  fn drop(&mut self) {
    let on_worker = thread::current().id() == self.caller_thread;
    let has_context = Handle::try_current().is_ok();
    if let Some(entered) = self.entered.take() {
      entered.send((on_worker, has_context)).ok();
    }
    if let Some(reply) = self.reply.take() {
      if reply.recv_timeout(dilated(STEP_TIMEOUT)).is_ok() {
        if let Some(completed) = self.completed.take() {
          completed.send(()).ok();
        }
      }
    }
  }
}

struct ObservedSpawner {
  async_task: &'static str,
  blocking_task: &'static str,
  blocking_on_worker: bool,
  dropper: &'static str,
  dropper_returned: bool,
  drop_on_worker: bool,
  drop_has_runtime_context: bool,
  worker_task_replied: bool,
}

impl ObservedSpawner {
  fn new() -> Self {
    Self {
      async_task: "NotSpawned",
      blocking_task: "NotBlocking",
      blocking_on_worker: false,
      dropper: "Idle",
      dropper_returned: false,
      drop_on_worker: false,
      drop_has_runtime_context: false,
      worker_task_replied: false,
    }
  }

  fn check_step(&self, row: &Row) -> Option<String> {
    if self.async_task != row.s.async_task {
      return Some(format!("asyncTask: observed={} expected={}", self.async_task, row.s.async_task));
    }
    if self.blocking_task != row.s.blocking_task {
      return Some(format!("blockingTask: observed={} expected={}", self.blocking_task, row.s.blocking_task));
    }
    if self.blocking_on_worker != row.s.blocking_on_worker {
      return Some(format!(
        "blockingOnWorker: observed={} expected={}",
        self.blocking_on_worker, row.s.blocking_on_worker
      ));
    }
    if self.dropper != row.s.dropper {
      return Some(format!("dropper: observed={} expected={}", self.dropper, row.s.dropper));
    }
    if self.dropper_returned != row.s.dropper_returned {
      return Some(format!("dropperReturned: observed={} expected={}", self.dropper_returned, row.s.dropper_returned));
    }
    if self.drop_on_worker != row.s.drop_on_worker {
      return Some(format!("dropOnWorker: observed={} expected={}", self.drop_on_worker, row.s.drop_on_worker));
    }
    if self.drop_has_runtime_context != row.s.drop_has_runtime_context {
      return Some(format!(
        "dropHasRuntimeContext: observed={} expected={}",
        self.drop_has_runtime_context, row.s.drop_has_runtime_context
      ));
    }
    if self.worker_task_replied != row.s.worker_task_replied {
      return Some(format!(
        "workerTaskReplied: observed={} expected={}",
        self.worker_task_replied, row.s.worker_task_replied
      ));
    }
    None
  }
}

fn replay(name: &str) -> Option<String> {
  let runtime =
    Builder::new_multi_thread().worker_threads(2).enable_time().build().expect("multi-thread runtime builds");
  let spawner = TokioSpawner::new(runtime.handle());
  let mut observed = ObservedSpawner::new();

  runtime.block_on(async {
    let mut async_cmd_tx: Option<oneshot::Sender<AsyncCommand>> = None;
    let mut async_handle: Option<JoinHandle<usize>> = None;
    let mut blocking_release_tx: Option<mpsc::Sender<()>> = None;
    let mut blocking_handle: Option<JoinHandle<()>> = None;
    let mut dropper_entered_rx: Option<oneshot::Receiver<(bool, bool)>> = None;
    let mut dropper_reply_tx: Option<mpsc::Sender<()>> = None;
    let mut dropper_completed_rx: Option<oneshot::Receiver<()>> = None;
    let mut disagreement: Option<String> = None;

    for row in trace(name) {
      match row.action.as_str() {
        | "init" | "initDropInlineOnWorker" | "initDropWithoutHandleEnter" | "initBlockingOnWorker" => {},
        | "spawnAsync" => {
          let (cmd_tx, cmd_rx) = oneshot::channel();
          let (started_tx, started_rx) = oneshot::channel();
          let handle = spawner.spawn(async move {
            started_tx.send(()).ok();
            match cmd_rx.await {
              | Ok(AsyncCommand::FinishOk) => 42,
              | Ok(AsyncCommand::Panic) => panic!("scripted async panic"),
              | Err(_) => 0,
            }
          });
          timeout(dilated(STEP_TIMEOUT), started_rx).await.expect("async task starts").unwrap();
          async_cmd_tx = Some(cmd_tx);
          async_handle = Some(handle);
          observed.async_task = "Running";
        },
        | "completeAsyncOk" => {
          async_cmd_tx.take().expect("async cmd channel").send(AsyncCommand::FinishOk).ok();
          let value = timeout(dilated(STEP_TIMEOUT), async_handle.take().expect("async handle"))
            .await
            .expect("async task completes")
            .expect("async task succeeds");
          assert_eq!(value, 42);
          observed.async_task = "CompletedOk";
        },
        | "panicAsync" => {
          async_cmd_tx.take().expect("async cmd channel").send(AsyncCommand::Panic).ok();
          let err = timeout(dilated(STEP_TIMEOUT), async_handle.take().expect("async handle"))
            .await
            .expect("async task completes")
            .expect_err("async task panics");
          assert!(err.is_panic());
          observed.async_task = "CompletedPanic";
        },
        | "cancelAsync" => {
          let handle = async_handle.take().expect("async handle");
          handle.abort();
          let err = timeout(dilated(STEP_TIMEOUT), handle)
            .await
            .expect("cancelled task finishes")
            .expect_err("cancelled task returns JoinError");
          assert!(err.is_cancelled());
          observed.async_task = "Cancelled";
        },
        | "spawnBlocking" => {
          let spawner_clone = spawner.clone();
          let (entered_tx, entered_rx) = oneshot::channel();
          let (release_tx, release_rx) = mpsc::channel();
          let (worker_tid, handle) = spawner
            .spawn(async move {
              let worker_tid = thread::current().id();
              let handle = spawner_clone.spawn_blocking(move || {
                let blocking_tid = thread::current().id();
                entered_tx.send(blocking_tid).ok();
                release_rx.recv_timeout(dilated(STEP_TIMEOUT)).ok();
              });
              (worker_tid, handle)
            })
            .await
            .expect("worker spawns blocking task");
          let blocking_tid = timeout(dilated(STEP_TIMEOUT), entered_rx).await.expect("blocking task starts").unwrap();
          observed.blocking_task = "BlockingInFlight";
          observed.blocking_on_worker = blocking_tid == worker_tid;
          blocking_release_tx = Some(release_tx);
          blocking_handle = Some(handle);
        },
        | "completeBlocking" => {
          blocking_release_tx.take().expect("blocking release").send(()).ok();
          timeout(dilated(STEP_TIMEOUT), blocking_handle.take().expect("blocking handle"))
            .await
            .expect("blocking task finishes")
            .expect("blocking task succeeds");
          observed.blocking_task = "BlockingDone";
          observed.blocking_on_worker = false;
        },
        | "invokeDetachedDropper" => {
          let spawner_clone = spawner.clone();
          let (entered_tx, entered_rx) = oneshot::channel();
          let (reply_tx, reply_rx) = mpsc::channel();
          let (completed_tx, completed_rx) = oneshot::channel();
          let returned_before_reply = Arc::new(AtomicBool::new(false));
          let returned_flag = Arc::clone(&returned_before_reply);

          spawner
            .spawn(async move {
              let caller_thread = thread::current().id();
              let dropper = spawner_clone.detached_dropper::<DropProbe>();
              dropper(DropProbe {
                caller_thread,
                entered: Some(entered_tx),
                reply: Some(reply_rx),
                completed: Some(completed_tx),
              });
              returned_flag.store(true, Ordering::Release);
            })
            .await
            .expect("worker invokes detached_dropper");

          let (on_worker, has_context) =
            timeout(dilated(STEP_TIMEOUT), entered_rx).await.expect("detached drop thread enters Drop::drop").unwrap();
          observed.dropper = "HandedOff";
          observed.dropper_returned = returned_before_reply.load(Ordering::Acquire);
          observed.drop_on_worker = on_worker;
          observed.drop_has_runtime_context = has_context;
          dropper_entered_rx = None;
          dropper_reply_tx = Some(reply_tx);
          dropper_completed_rx = Some(completed_rx);
        },
        | "enterDropperContext" => {
          let _ = dropper_entered_rx.take();
          observed.dropper = "DropRunning";
        },
        | "dropperAwaitsReply" => {
          let completed_rx = dropper_completed_rx.as_mut().expect("completed receiver");
          assert!(matches!(completed_rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
          observed.dropper = "AwaitingRuntimeReply";
        },
        | "workerRepliesToDropper" => {
          let reply_tx = dropper_reply_tx.take().expect("reply sender");
          spawner
            .spawn(async move {
              reply_tx.send(()).expect("worker sends reply to detached drop");
            })
            .await
            .expect("worker reply task runs");
          timeout(dilated(STEP_TIMEOUT), dropper_completed_rx.take().expect("completed receiver"))
            .await
            .expect("detached drop completes after reply")
            .unwrap();
          observed.worker_task_replied = true;
          observed.dropper = "DropCompleted";
        },
        | action => panic!("unmapped Quint action {action}"),
      }

      if let Some(reason) = observed.check_step(&row) {
        disagreement = Some(format!("{}: {reason}", row.action));
        break;
      }
    }

    if let Some(tx) = blocking_release_tx.take() {
      tx.send(()).ok();
    }
    if let Some(handle) = blocking_handle.take() {
      let _ = timeout(dilated(STEP_TIMEOUT), handle).await;
    }
    if let Some(tx) = dropper_reply_tx.take() {
      tx.send(()).ok();
    }
    if let Some(rx) = dropper_completed_rx.take() {
      let _ = timeout(dilated(STEP_TIMEOUT), rx).await;
    }
    disagreement
  })
}

#[test]
fn tokio_spawner_replays_selected_runs() {
  for name in [
    "spawnAndBlockingOffWorkerTest",
    "spawnCancelAndPanicTest",
    "spawnPanicTest",
    "detachedDropperCompletesOffWorkerWithContextTest",
  ] {
    assert_eq!(replay(name), None, "{name}");
  }
}

#[test]
fn tokio_spawner_rejects_control_mutants() {
  let drop_inline = replay("dropInlineOnWorkerControlTest").expect("dropInlineOnWorker must diverge");
  assert_eq!(drop_inline, "invokeDetachedDropper: dropperReturned: observed=true expected=false");

  let drop_no_ctx = replay("dropWithoutHandleEnterControlTest").expect("dropWithoutHandleEnter must diverge");
  assert_eq!(drop_no_ctx, "invokeDetachedDropper: dropHasRuntimeContext: observed=true expected=false");

  let blocking_on_worker = replay("blockingOnWorkerControlTest").expect("blockingOnWorker must diverge");
  assert_eq!(blocking_on_worker, "spawnBlocking: blockingOnWorker: observed=false expected=true");
}

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}
