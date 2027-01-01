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

//! Replay supervised writes and caller-controlled port futures on the same executor.

mod support;

use std::{
  cell::RefCell,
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

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, actor_system::ActorSystem};
use fraktor_persistence_adaptor_tokio::{TokioJournal, TokioPluginExecutor, TokioSnapshotStore};
use fraktor_persistence_kernel::{
  extension::{Persistence, PersistenceSetup},
  journal::protocol::WriteResponse,
  snapshot::protocol::{LoadSnapshot, LoadSnapshotResult},
};
use fraktor_persistence_port::{
  journal::{JournalPort, WriteResult},
  snapshot::{SnapshotError, SnapshotSelection, SnapshotStorePort},
};
use fraktor_persistence_tck::drive_port_future;
use fraktor_persistence_testkit::{
  dilated,
  memory::{InMemoryJournal, InMemorySnapshotStore},
};
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;
use tokio::{
  runtime::{Builder, Handle, Runtime},
  sync::oneshot,
  task::JoinHandle,
};

use support::{system_with_persistence, write_request, OpenWrite, TokioTimerJournal};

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
  LeakUnpolled,
  ReleaseOnReply,
}

#[derive(Debug, PartialEq)]
struct Mismatch {
  action: String,
  field: &'static str,
  expected: String,
  actual: String,
}

type Difference = Rc<RefCell<Option<Mismatch>>>;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum PortCall {
  #[default]
  Unused,
  Reserved,
  Running,
  Detached,
  Released,
  Completed,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum Request {
  #[default]
  Unsent,
  Waiting,
  Answered,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  port: PortCall,
  request: Request,
  pending: i64,
  finished: i64,
  cancelled: bool,
  panicked: i64,
  app_stopped: bool,
  refused: bool,
  external_alive: bool,
  stopped: bool,
  #[serde(skip)]
  action: String,
  #[serde(skip)]
  difference: Difference,
}

impl PartialEq for Observation {
  fn eq(&self, actual: &Self) -> bool {
    // Both runners put the specification on the left. Keep only the first divergence.
    macro_rules! compare {
      ($field:ident, $name:literal) => {
        if self.$field != actual.$field {
          actual.difference.borrow_mut().get_or_insert_with(|| Mismatch {
            action: actual.action.clone(),
            field: $name,
            expected: format!("{:?}", self.$field),
            actual: format!("{:?}", actual.$field),
          });
          return false;
        }
      };
    }
    compare!(cancelled, "cancelled");
    compare!(port, "port");
    compare!(request, "request");
    compare!(pending, "pending");
    compare!(finished, "finished");
    compare!(panicked, "panicked");
    compare!(app_stopped, "appStopped");
    compare!(refused, "refused");
    compare!(external_alive, "externalAlive");
    compare!(stopped, "stopped");
    true
  }
}

struct Supervisor {
  system: ActorSystem,
  actor: ActorRef,
  probe: TestProbe,
  journal: Arc<InMemoryJournal>,
  opened: mpsc::Receiver<OpenWrite>,
  release: Option<oneshot::Sender<bool>>,
}

impl Supervisor {
  fn new(owner: &TokioPluginExecutor, supplied: Option<&Runtime>) -> (Self, Handle) {
    let journal = Arc::new(InMemoryJournal::new());
    let storage = journal.clone();
    let (started, opened) = mpsc::channel();
    let create = move || TokioTimerJournal { started: Some(started.clone()), inner: storage.clone() };
    let settings = match supplied {
      | Some(pool) => TokioJournal::plugin_settings(pool.handle().clone(), create),
      | None => TokioJournal::owned_plugin_settings(owner, create),
    };
    // Observe shutdown through the same owned pool even if a mutant misroutes journal calls.
    let (ready, handle) = mpsc::channel();
    let snapshots = TokioSnapshotStore::owned_plugin_settings(owner, move || {
      ready.send(Handle::current()).expect("snapshot workers");
      InMemorySnapshotStore::new()
    });
    let setup = PersistenceSetup::new().with_plugin("journal", settings).with_plugin("snapshots", snapshots);
    let mut system = system_with_persistence(setup);
    let persistence = Persistence::get(&system.downgrade()).expect("persistence");
    let actor = persistence.journal_for("journal").expect("journal actor");
    let snapshots = persistence.snapshot_store_for("snapshots").expect("snapshot actor");
    let mut probe = TestProbe::new(&mut system);
    snapshots.tell(
      LoadSnapshot { persistence_id: "init".into(), criteria: SnapshotSelection::latest(), to_sequence_nr: u64::MAX },
      probe.ref_handle(),
    );
    probe.expect_msg_type::<LoadSnapshotResult>();
    let worker = handle.recv_timeout(wait()).expect("plugin handle");
    (Self { system, actor, probe, journal, opened, release: None }, worker)
  }

  fn write(&mut self) {
    self.actor.tell(write_request("supervised", &self.probe), self.probe.ref_handle());
    let (_, release, _, _) = self.opened.recv_timeout(wait()).expect("actor started write");
    self.release = Some(release);
  }

  fn reply(&mut self) -> bool {
    let _released = self.release.take().expect("open actor write").send(false);
    let batch = self.probe.expect_msg_type::<WriteResponse>();
    let event = self.probe.expect_msg_type::<WriteResponse>();
    match (batch, event) {
      | (
        WriteResponse::WriteMessagesSuccessful,
        WriteResponse::WriteMessageSuccess { persistent, actor_instance_id: 1 },
      ) if persistent.persistence_id.as_ref() == "supervised" && self.journal.raw_record_count("supervised") == 1 => {
        true
      },
      | (
        WriteResponse::WriteMessagesFailed { write_count: 1, cause },
        WriteResponse::WriteMessageFailure { actor_instance_id: 1, .. },
      ) if cause.to_string().contains("write timer cancelled") && self.journal.raw_record_count("supervised") == 0 => {
        false
      },
      | (WriteResponse::WriteMessagesFailed { cause, .. }, _) => panic!("unexpected supervised failure: {cause}"),
      | _ => panic!("unexpected write replies or stored record count"),
    }
  }
}

impl Drop for Supervisor {
  fn drop(&mut self) {
    if let Some(release) = self.release.take() {
      let _released = release.send(false);
    }
    drive_port_future(self.system.terminate(), wait())
      .expect("system terminated")
      .expect("no report of the end failed");
  }
}

type Reply = Pin<Box<dyn Future<Output = WriteResult> + Send>>;

struct Port {
  journal: Arc<TokioJournal<TokioTimerJournal>>,
  opened: mpsc::Receiver<OpenWrite>,
  reply: Option<Reply>,
  first: Option<oneshot::Sender<()>>,
  worker: Option<OpenWrite>,
  leaked: Option<Reply>,
  misplaced: Option<(Handle, TokioTimerJournal)>,
}

impl Port {
  fn new(owner: &TokioPluginExecutor, misplaced: Option<Handle>) -> Self {
    let (started, opened) = mpsc::channel();
    let misplaced = misplaced.map(|handle| {
      (handle, TokioTimerJournal { started: Some(started.clone()), inner: Arc::new(InMemoryJournal::new()) })
    });
    let inner = TokioTimerJournal { started: Some(started), inner: Arc::new(InMemoryJournal::new()) };
    Self {
      journal: Arc::new(TokioJournal::owned(inner, owner)),
      opened,
      reply: None,
      first: None,
      worker: None,
      leaked: None,
      misplaced,
    }
  }

  fn reserve(&mut self) {
    let (first, gate) = oneshot::channel();
    let journal = self.journal.clone();
    let misplaced = self.misplaced.take();
    // Poll only the outer owner of the borrow. The actual port future stays unpolled at the gate.
    let mut reply = Box::pin(async move {
      let call = journal.write_messages(vec![]);
      gate.await.expect("first poll");
      if let Some((handle, raw)) = misplaced {
        // Mutant: the reply alone holds the real reservation. The spawned worker gets none.
        let task = handle.spawn(async move { raw.write_messages(vec![]).await });
        let result = task.await;
        drop(call);
        match result {
          | Ok(reply) => reply,
          | Err(error) => resume_unwind(error.into_panic()),
        }
      } else {
        call.await
      }
    });
    assert!(reply.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending(), "reserve passed the gate");
    self.first = Some(first);
    self.reply = Some(reply);
  }

  fn first_poll(&mut self) {
    self.first.take().expect("reservation").send(()).expect("open gate");
    let reply = self.reply.as_mut().expect("reserved future");
    assert!(
      reply.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending(),
      "worker finished before release"
    );
    self.worker = Some(self.opened.recv_timeout(wait()).expect("worker started"));
  }

  fn unpolled_drop(&mut self, leak: bool) {
    let call = self.reply.take().expect("unpolled future");
    if leak {
      self.leaked = Some(call);
    } else {
      drop(call);
    }
    self.first.take();
    assert!(self.opened.try_recv().is_err(), "unpolledDrop started storage");
  }

  fn complete(&mut self, panic_on_poll: bool, observed: &mut Observation) {
    let (_, release, _, completed) = self.worker.take().expect("running worker");
    let _released = release.send(panic_on_poll);
    if let Some(reply) = self.reply.take() {
      match catch_unwind(AssertUnwindSafe(|| drive_port_future(reply, wait()))) {
        | Ok(Some(Ok(_))) => {},
        | Ok(Some(Err(error))) => panic!("unexpected storage failure: {error}"),
        | Ok(None) => panic!("journal did not reply"),
        | Err(payload) if payload.downcast_ref::<&str>() == Some(&"journal poll failed") => {
          observed.panicked += 1;
          return;
        },
        | Err(payload) => resume_unwind(payload),
      }
    }
    // The plugin, independently of the caller, reports the end of the actual storage operation.
    match drive_port_future(completed, wait()) {
      | Some(Ok(true)) => observed.finished += 1,
      | Some(Err(_)) => observed.cancelled = true,
      | _ => panic!("storage failed or stalled"),
    }
  }

  fn state(&self, previous: PortCall) -> PortCall {
    match (self.first.is_some(), self.worker.is_some(), self.reply.is_some()) {
      | (true, false, true) => PortCall::Reserved,
      | (false, true, true) => PortCall::Running,
      | (false, true, false) => PortCall::Detached,
      | (false, false, false) if previous == PortCall::Reserved => PortCall::Released,
      | (false, false, false) if matches!(previous, PortCall::Running | PortCall::Detached) => PortCall::Completed,
      | (false, false, false) => previous,
      | _ => panic!("invalid port state"),
    }
  }
}

struct Scene {
  fault: Fault,
  owner: Option<TokioPluginExecutor>,
  application: Option<Runtime>,
  doomed: Option<Runtime>,
  supervisor: Supervisor,
  port: Port,
  store: TokioSnapshotStore<InMemorySnapshotStore>,
  workers: Handle,
  shutdown: JoinHandle<()>,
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
    let supplied = if fault == Fault::UseApplication { Some(&application) } else { doomed.as_ref() };
    let (supervisor, worker) = Supervisor::new(&owner, supplied);
    let port = Port::new(&owner, (fault == Fault::ReleaseOnReply).then(|| worker.clone()));
    let store = TokioSnapshotStore::owned(InMemorySnapshotStore::new(), &owner);
    Self {
      fault,
      owner: Some(owner),
      application: Some(application),
      doomed,
      supervisor,
      port,
      store,
      shutdown: worker.spawn(pending()),
      workers: worker,
      observed: Observation { external_alive: true, difference, ..Observation::default() },
    }
  }

  fn probe(&mut self) {
    let late = self.store.load_snapshot("late", SnapshotSelection::latest());
    self.observed.refused = matches!(drive_port_future(late, wait()), Some(Err(SnapshotError::Unavailable(_))));
  }

  fn close(&mut self) {
    self.doomed.take();
    if self.fault != Fault::KeepAccepting {
      drop(self.owner.take());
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

  fn observe_calls(&mut self) {
    self.observed.port = self.port.state(self.observed.port);
    if self.supervisor.release.is_some() {
      self.observed.request = Request::Waiting;
    } else if self.observed.request == Request::Waiting {
      self.observed.request = Request::Answered;
    }
    self.observed.pending =
      i64::from(self.supervisor.release.is_some()) + i64::from(self.port.first.is_some() || self.port.worker.is_some());
  }
}

impl ReplayDriver for Scene {
  type State = Observation;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "init" => *self = Self::new(self.fault, self.observed.difference.clone()),
      | "supervisedWrite" => self.supervisor.write(),
      | "supervisedReply" => {
        if self.supervisor.reply() {
          self.observed.finished += 1;
        } else {
          self.observed.cancelled = true;
        }
      },
      | "reserve" => self.port.reserve(),
      | "firstPoll" => self.port.first_poll(),
      | "unpolledDrop" => self.port.unpolled_drop(self.fault == Fault::LeakUnpolled),
      | "replyDrop" => drop(self.port.reply.take().expect("pending reply")),
      | "workerComplete" => {
        if self.observed.port == PortCall::Detached && self.owner.is_none() && self.supervisor.release.is_none() {
          // Let an erroneously unleased worker encounter shutdown before opening its timer gate.
          if let Some(result) = drive_port_future(&mut self.shutdown, dilated(Duration::from_millis(50))) {
            let error = result.expect_err("pending shutdown observer completed");
            assert!(error.is_cancelled(), "workerComplete observer panicked");
            self.observed.cancelled = true;
          }
        }
        self.port.complete(false, &mut self.observed);
      },
      | "unwind" => self.port.complete(true, &mut self.observed),
      | "stopApplication" => {
        self.application.take();
        self.observed.app_stopped = self.application.is_none();
      },
      | "dropOwner" => self.close(),
      | "retry" => self.probe(),
      | "awaitStop" => {
        let termination = drive_port_future(&mut self.shutdown, dilated(Duration::from_secs(1)));
        self.observed.stopped = match termination {
          | Some(Err(error)) if error.is_cancelled() => true,
          | None => {
            // A timeout alone does not establish a leak. The pool must still execute a fresh task.
            drive_port_future(self.workers.spawn(async {}), wait())
              .expect("worker probe timed out")
              .expect("live pool");
            false
          },
          | other => panic!("unexpected shutdown observer result: {other:?}"),
        };
      },
      | other => return Err(io::Error::other(format!("unknown action {other}")).into()),
    }
    self.observed.action = step.action_taken().to_owned();
    self.observe_calls();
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

fn replay(fault: Fault) -> Option<Mismatch> {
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
          max_steps: Some(9),
          max_samples: Some(40),
        },
      },
    ),
  };
  match (result, difference.take()) {
    | (Ok(()), None) => None,
    | (Err(_), Some(mismatch)) => Some(mismatch),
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
  let lost_write = || Mismatch {
    action: "supervisedReply".into(),
    field: "cancelled",
    expected: "false".into(),
    actual: "true".into(),
  };
  assert_eq!(replay(Fault::KillOnDrop), Some(lost_write()), "supervisedReply.cancelled after owner drop");
  assert_eq!(replay(Fault::UseApplication), Some(lost_write()), "supervisedReply.cancelled after application shutdown");
  assert_eq!(
    replay(Fault::KeepAccepting),
    Some(Mismatch { action: "dropOwner".into(), field: "refused", expected: "true".into(), actual: "false".into() }),
    "dropOwner.refused accepted a late call"
  );
  assert_eq!(
    replay(Fault::StopExternal),
    Some(Mismatch {
      action: "dropOwner".into(),
      field: "externalAlive",
      expected: "true".into(),
      actual: "false".into(),
    }),
    "dropOwner.externalAlive stopped a supplied executor"
  );
  assert_eq!(
    replay(Fault::LeakUnpolled),
    Some(Mismatch { action: "awaitStop".into(), field: "stopped", expected: "true".into(), actual: "false".into() }),
    "awaitStop.stopped leaked the unpolled reservation"
  );
  assert_eq!(
    replay(Fault::ReleaseOnReply),
    Some(Mismatch {
      action: "workerComplete".into(),
      field: "cancelled",
      expected: "false".into(),
      actual: "true".into(),
    }),
    "workerComplete.cancelled lost the detached worker"
  );
}
