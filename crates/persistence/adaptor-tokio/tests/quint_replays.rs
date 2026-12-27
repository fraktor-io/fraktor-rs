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

//! Replay executor shutdown against real Tokio tasks, including a journal that panics during polling.

mod support;

use std::{
  cell::Cell,
  future::{pending, Future},
  io,
  num::NonZeroUsize,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  path::Path,
  pin::Pin,
  rc::Rc,
  sync::{mpsc, Arc},
  task::{Context, Waker},
  time::Duration,
};

use fraktor_persistence_adaptor_tokio::{TokioJournal, TokioPluginExecutor, TokioSnapshotStore};
use fraktor_persistence_port::{
  journal::{JournalPort, WriteResult},
  snapshot::{SnapshotError, SnapshotSelection, SnapshotStorePort},
};
use fraktor_persistence_testkit::{
  dilated,
  memory::{InMemoryJournal, InMemorySnapshotStore},
  tck::drive_port_future,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;
use tokio::{
  runtime::{Builder, Runtime},
  sync::oneshot,
  task::JoinHandle,
};

use support::{OpenWrite, TokioTimerJournal};

fn wait() -> Duration {
  dilated(Duration::from_secs(5))
}

#[derive(Clone, Copy, PartialEq)]
enum Fault {
  None,
  UseApplication,
  KillOnDrop,
  KeepAccepting,
  StopExternal,
}

type Difference = Rc<Cell<Option<&'static str>>>;

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  pending: i64,
  finished: i64,
  cancelled: bool,
  panicked: i64,
  app_stopped: bool,
  refused: bool,
  external_alive: bool,
  stopped: bool,
  #[serde(skip)]
  difference: Difference,
}

impl PartialEq for Observation {
  fn eq(&self, actual: &Self) -> bool {
    let fields = [
      ("pending", self.pending == actual.pending),
      ("cancelled", self.cancelled == actual.cancelled),
      ("finished", self.finished == actual.finished),
      ("panicked", self.panicked == actual.panicked),
      ("appStopped", self.app_stopped == actual.app_stopped),
      ("refused", self.refused == actual.refused),
      ("externalAlive", self.external_alive == actual.external_alive),
      ("stopped", self.stopped == actual.stopped),
    ];
    if let Some((name, _)) = fields.into_iter().find(|(_, equal)| !equal) {
      actual.difference.set(Some(name));
      return false;
    }
    true
  }
}

struct Call {
  release: oneshot::Sender<bool>,
  reply: Pin<Box<dyn Future<Output = WriteResult> + Send>>,
}

struct Scene {
  fault: Fault,
  owner: Option<TokioPluginExecutor>,
  application: Option<Runtime>,
  doomed: Option<Runtime>,
  journal: Arc<TokioJournal<TokioTimerJournal>>,
  store: TokioSnapshotStore<InMemorySnapshotStore>,
  opened: mpsc::Receiver<OpenWrite>,
  calls: Vec<Call>,
  shutdown: Option<JoinHandle<()>>,
  observed: Observation,
}

fn pool() -> Runtime {
  Builder::new_multi_thread().enable_all().worker_threads(1).build().expect("test workers")
}

impl Scene {
  fn new(fault: Fault, difference: Difference) -> Self {
    let owner = TokioPluginExecutor::new(NonZeroUsize::MIN).expect("plugin workers");
    let application = pool();
    let doomed = (fault == Fault::KillOnDrop).then(pool);
    let (started, opened) = mpsc::channel();
    let inner = TokioTimerJournal { started: Some(started), inner: Arc::new(InMemoryJournal::new()) };
    let journal = match fault {
      | Fault::KillOnDrop => TokioJournal::new(inner, doomed.as_ref().expect("doomed").handle().clone()),
      | Fault::UseApplication => TokioJournal::new(inner, application.handle().clone()),
      | _ => TokioJournal::owned(inner, &owner),
    };
    let store = TokioSnapshotStore::owned(InMemorySnapshotStore::new(), &owner);
    Self {
      fault,
      owner: Some(owner),
      application: Some(application),
      doomed,
      journal: Arc::new(journal),
      store,
      opened,
      calls: Vec::new(),
      shutdown: None,
      observed: Observation { external_alive: true, difference, ..Observation::default() },
    }
  }

  fn start(&mut self) {
    let journal = self.journal.clone();
    let mut reply = Box::pin(async move { journal.write_messages(vec![]).await });
    let first = reply.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(first.is_pending(), "start returned before the write was released");
    let (worker, release, _) = self.opened.recv_timeout(wait()).expect("journal started");
    if self.fault != Fault::UseApplication {
      self.shutdown.get_or_insert_with(|| worker.spawn(pending()));
    }
    self.calls.push(Call { release, reply });
  }

  fn end(&mut self, panic_on_poll: bool) {
    let Call { release, reply } = self.calls.pop().expect("outstanding call");
    let _released = release.send(panic_on_poll);
    match catch_unwind(AssertUnwindSafe(|| drive_port_future(reply, wait()))) {
      | Ok(Some(Ok(_))) => self.observed.finished += 1,
      | Ok(Some(Err(_))) => self.observed.cancelled = true,
      | Ok(None) => panic!("journal did not reply"),
      | Err(payload) if payload.downcast_ref::<&str>() == Some(&"journal poll failed") => self.observed.panicked += 1,
      | Err(payload) => resume_unwind(payload),
    }
  }

  fn probe(&mut self) {
    let late = self.store.load_snapshot("late", SnapshotSelection::latest());
    self.observed.refused = matches!(drive_port_future(late, wait()), Some(Err(SnapshotError::Unavailable(_))));
  }

  fn close(&mut self) {
    self.doomed.take();
    if self.fault != Fault::KeepAccepting {
      let owner = self.owner.take().expect("owner");
      if self.shutdown.is_some() {
        drop(owner);
      } else {
        owner.shutdown_and_wait().expect("idle shutdown");
      }
    }
    self.probe();
    let external = pool();
    let handle = external.handle().clone();
    let journal = TokioJournal::new(InMemoryJournal::new(), handle.clone());
    drop(journal);
    if self.fault == Fault::StopExternal {
      drop(external);
    }
    self.observed.external_alive = matches!(drive_port_future(handle.spawn(async {}), wait()), Some(Ok(())));
  }
}

impl ReplayDriver for Scene {
  type State = Observation;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "init" => *self = Self::new(self.fault, self.observed.difference.clone()),
      | "start" => self.start(),
      | "stopApplication" => {
        self.application.take();
        self.observed.app_stopped = self.application.is_none();
      },
      | "dropOwner" => self.close(),
      | "finish" => self.end(false),
      | "unwind" => self.end(true),
      | "retry" => self.probe(),
      | "awaitStop" => {
        self.observed.stopped = self.shutdown.take().map_or_else(
          || self.owner.is_none(),
          |task| matches!(drive_port_future(task, wait()), Some(Err(error)) if error.is_cancelled()),
        );
      },
      | other => return Err(io::Error::other(format!("unknown action {other}")).into()),
    }
    self.observed.pending = self.calls.len() as i64;
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.observed.clone())
  }

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }
}

impl State<Scene> for Observation {
  fn from_driver(driver: &Scene) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Scene {
  type State = Observation;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], ..DriverConfig::default() }
  }
}

fn replay(fault: Fault) -> Option<&'static str> {
  let difference = Difference::default();
  let driver = Scene::new(fault, difference.clone());
  let result = match ReplayMode::from_env().expect("replay mode") {
    | ReplayMode::Cache => {
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), "tokio_plugin_executor_impl/step", driver)
    },
    | ReplayMode::Live => run_test(
      driver,
      Config {
        test_name: "step".into(),
        gen_config: RunConfig {
          spec: "specs/impl/tokio_plugin_executor_impl.qnt".into(),
          main: None,
          init: Some("init".into()),
          step: Some("step".into()),
          seed: "0x739".into(),
          max_steps: Some(7),
          max_samples: Some(24),
        },
      },
    ),
  };
  match (result, difference.get()) {
    | (Ok(()), None) => None,
    | (Err(_), Some(field)) => Some(field),
    | (result, mismatch) => panic!("unexpected replay outcome {result:?}, field {mismatch:?}"),
  }
}

#[test]
#[ignore = "run with the Quint replay suite"]
fn executor_matches_quint() {
  assert_eq!(replay(Fault::None), None, "executor diverged");
}

#[test]
#[ignore = "run with the Quint replay suite"]
fn executor_rejects_mutants() {
  assert_eq!(replay(Fault::KillOnDrop), Some("cancelled"), "drop lost a write");
  assert_eq!(replay(Fault::UseApplication), Some("cancelled"), "application shutdown cancelled the pending poll");
  assert_eq!(replay(Fault::KeepAccepting), Some("refused"), "accepted a late call");
  assert_eq!(replay(Fault::StopExternal), Some("externalAlive"), "stopped a supplied executor");
}
