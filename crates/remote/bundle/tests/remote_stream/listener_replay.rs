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

//! Replay of `crates/remote/adaptor-std/specs/interface/std_bound_listener_contract.qnt` on real sockets (#3832).
//!
//! Some calls of a walk come while the process has no free file descriptor. Each test therefore runs in a process of
//! its own, with a low limit, so that no other test notices.

use std::{
  env,
  fs::File,
  future::Future,
  net::{SocketAddr, TcpListener, TcpStream},
  pin::Pin,
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::channel,
    Arc, Mutex,
  },
  task::{Context, Waker},
  thread,
};

use fraktor_remote::StdRemoteBundle;
use fraktor_remote_adaptor_std::{
  tcp::{stream::StdBoundListener, StdTcpListener},
  RecordingFlightRecorder,
};
use fraktor_remote_port::tcp::{ConnectionAcceptor, RemoteTcpIncomingPort, RemoteTcpListenerPort};
use fraktor_testkit_itf::replay::ReplayMode;
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};

use super::{
  super::remote_tls::{drive, drive_broken_watched, patience, replay_cached, Picks, Replayed, Watch},
  node::{settings, HOST},
  outbound_replay::Variant,
  reset,
};

/// Set in the process that has the low limit.
const ALONE: &str = "FRAKTOR_LISTENER_REPLAY_ALONE";
/// `EMFILE` of Linux and macOS.
const TOO_MANY_OPEN_FILES: i32 = 24;

/// Runs `replay`, the work of the test `name`, in a process that may open 256 files.
fn alone(name: &str, replay: impl FnOnce()) {
  if env::var_os(ALONE).is_some() {
    return replay();
  }
  let test = format!("remote_stream::listener_replay::{name}");
  let output = Command::new("sh")
    .args(["-c", "ulimit -S -n 256 && exec \"$@\"", "sh"])
    .arg(env::current_exe().expect("the path of this test"))
    .args([test.as_str(), "--exact", "--include-ignored"])
    .env(ALONE, "1")
    .output()
    .expect("a shell");
  let told = String::from_utf8_lossy(&output.stdout);
  let failed = String::from_utf8_lossy(&output.stderr);
  assert!(output.status.success() && told.contains("test result: ok. 1 passed"), "{told}\n{failed}");
}

/// Opens files until the process has no free descriptor.
fn take_every_descriptor() -> Vec<File> {
  let mut taken = Vec::new();
  loop {
    match File::open("/dev/null") {
      | Ok(file) => taken.push(file),
      | Err(error) => {
        assert_eq!(error.raw_os_error(), Some(TOO_MANY_OPEN_FILES), "{error}");
        return taken;
      },
    }
  }
}

fn picked_descriptors(picks: &Picks<'_>) -> bool {
  match picks.get::<Variant>("descriptors").tag.as_str() {
    | "Available" => true,
    | "Exhausted" => false,
    | other => panic!("unknown descriptors `{other}`"),
  }
}

/// The connections that the listener has handed out. A connection that is dropped is reset, and the peer could notice
/// that before its `connect` comes back.
#[derive(Default)]
struct Accepted {
  count: AtomicUsize,
  open: Mutex<Vec<Box<dyn RemoteTcpIncomingPort>>>,
}

struct Keeping(Arc<Accepted>);

impl ConnectionAcceptor for Keeping {
  fn accepted(&self, connection: Box<dyn RemoteTcpIncomingPort>) {
    self.0.open.lock().expect("no test panics with the connections").push(connection);
    self.0.count.fetch_add(1, Ordering::SeqCst);
  }
}

/// Waits for `future` on this thread.
fn wait(mut future: Pin<Box<dyn Future<Output = ()> + Send>>) {
  while future.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending() {
    thread::yield_now();
  }
}

/// One listener with its peers.
struct Walk {
  listener: Option<Arc<StdBoundListener>>,
  address: SocketAddr,
  accepted: Arc<Accepted>,
  answers: usize,
  refusals: usize,
  peers: Vec<TcpStream>,
}

impl Walk {
  fn new() -> Self {
    let recorder = Arc::new(RecordingFlightRecorder::new());
    let config = StdRemoteBundle::bind_config(HOST, 0, &settings(false, |_| {})).expect("bind config");
    let listener = StdTcpListener::bind(&config, &*recorder).expect("bind");
    let address = listener.local_addr();
    let listener = Some(Arc::new(StdBoundListener::new(listener, recorder)));
    Self { listener, address, accepted: Arc::default(), answers: 0, refusals: 0, peers: Vec::new() }
  }

  const fn listener(&self) -> &Arc<StdBoundListener> {
    self.listener.as_ref().expect("a listener that is not dropped")
  }

  fn listen(&mut self) {
    let listens = self.listener().listen(Box::new(Keeping(Arc::clone(&self.accepted))));
    self.refusals += usize::from(listens.is_err());
  }

  /// Closes the connections, which would keep the address from another listener on some systems.
  fn close_connections(&self) {
    self.accepted.open.lock().expect("no test panics with the connections").clear();
  }

  /// Unbinds on another thread, because a listener that does not let go of its thread never comes back.
  fn unbind(&mut self, has_descriptors: bool) {
    self.close_connections();
    let (listener, (ended, ends)) = (Arc::clone(self.listener()), channel());
    let taken = if has_descriptors { Vec::new() } else { take_every_descriptor() };
    let unbinding = thread::spawn(move || {
      wait(listener.unbind());
      drop(listener);
      // The walk has gone on without an answer that comes too late.
      match ended.send(()) {
        | Ok(_) | Err(_) => {},
      }
    });
    let is_answered = ends.recv_timeout(patience()).is_ok();
    drop(taken);
    if is_answered {
      unbinding.join().expect("`unbind` does not panic");
      self.answers += 1;
    }
  }

  fn drop_listener(&mut self, has_descriptors: bool) {
    self.close_connections();
    let listener = self.listener.take().and_then(Arc::into_inner).expect("the only reference");
    let taken = if has_descriptors { Vec::new() } else { take_every_descriptor() };
    drop(listener);
    drop(taken);
  }

  fn observer(&self) -> impl Fn() -> Value + use<> {
    let (accepted, address) = (Arc::clone(&self.accepted), self.address);
    let (answers, refusals) = (self.answers, self.refusals);
    move || {
      json!({ "state": {
        "accepted": accepted.count.load(Ordering::SeqCst),
        "answers": answers,
        "refusals": refusals,
        "isAddressTaken": TcpListener::bind(address).is_err(),
      } })
    }
  }
}

impl Drop for Walk {
  /// The walk looks at the listener, and not at the ends of its peers.
  fn drop(&mut self) {
    self.peers.drain(..).for_each(reset);
  }
}

struct Harness(Option<Walk>);

impl Harness {
  const fn walk(&self) -> &Walk {
    self.0.as_ref().expect("a walk")
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    if matches!(action, "init" | "bindAnother") {
      self.0 = Some(Walk::new());
      return;
    }
    let walk = self.0.as_mut().expect("a walk");
    match action {
      | "listen" | "listenAgain" | "listenTooLate" | "mutantForgetWaiting" => walk.listen(),
      | "connect" => walk.peers.push(TcpStream::connect(walk.address).expect("a connection")),
      | "unbind" => walk.unbind(picked_descriptors(picks)),
      | "unbindAgain" | "mutantUnbindKeepsAddress" => walk.unbind(true),
      | "mutantUnbindHangs" => walk.unbind(false),
      | "dropListener" => walk.drop_listener(picked_descriptors(picks)),
      | "mutantDropLeaks" => walk.drop_listener(false),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    self.walk().observer()()
  }

  /// The connections and the end of a dropped listener come from its thread.
  fn watch(&self) -> Option<Watch> {
    Some(Watch::new(self.walk().observer(), patience()))
  }
}

/// The walks of a replay, and of the replay of a mutant.
const WALKS: usize = 40;
const BROKEN_WALKS: usize = 10;

fn config(step: &str, walks: usize) -> Config<RunConfig> {
  Config {
    test_name: format!("std_bound_listener {step}"),
    gen_config: RunConfig {
      spec: "../adaptor-std/specs/interface/std_bound_listener_contract.qnt".into(),
      main: None,
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(walks),
      max_steps: Some(20),
      seed: "0x3832".to_owned(),
    },
  }
}

fn assert_matches_the_spec(mode: ReplayMode) {
  let expected = [
    "bindAnother",
    "connect",
    "dropListener",
    "init",
    "listen",
    "listenAgain",
    "listenTooLate",
    "unbind",
    "unbindAgain",
  ];
  let (driver, log) = drive("step", Harness(None));
  let outcome = if mode == ReplayMode::Cache {
    replay_cached(driver, "std_bound_listener_contract/step")
  } else {
    run_test(driver, config("step", WALKS))
  };
  assert_eq!(log.assert_followed(outcome), expected.map(str::to_owned).into());
}

/// Each row breaks one rule. Every walk of it that parts from the code must do so at the action that breaks the
/// rule, and only on what the rule governs. The first two are the listener before #3832.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let rows: [(&str, &[&str]); 4] = [
    ("UnbindHangs", &["state.answers", "state.isAddressTaken"]),
    ("DropLeaks", &["state.isAddressTaken"]),
    ("UnbindKeepsAddress", &["state.isAddressTaken"]),
    ("ForgetWaiting", &["state.accepted"]),
  ];
  for (name, governed) in rows {
    let (step, action) = (format!("mutantStep{name}"), format!("mutant{name}"));
    let (driver, log) = drive_broken_watched(&step, Harness(None), &action, governed);
    let outcome = if mode == ReplayMode::Cache {
      replay_cached(driver, &format!("std_bound_listener_contract/{step}"))
    } else {
      run_test(driver, config(&step, BROKEN_WALKS))
    };
    log.assert_rejected(outcome, BROKEN_WALKS, &[&action], governed);
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_bound_listener_matches_quint_spec() {
  alone("std_bound_listener_matches_quint_spec", || assert_matches_the_spec(mode_of_the_run()));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_bound_listener_rejects_each_mutant() {
  alone("std_bound_listener_rejects_each_mutant", || assert_rejects_each_mutant(mode_of_the_run()));
}

#[test]
fn std_bound_listener_matches_the_cached_walks() {
  alone("std_bound_listener_matches_the_cached_walks", || assert_matches_the_spec(ReplayMode::Cache));
}

#[test]
fn std_bound_listener_rejects_each_cached_mutant() {
  alone("std_bound_listener_rejects_each_cached_mutant", || assert_rejects_each_mutant(ReplayMode::Cache));
}
