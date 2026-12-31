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

//! Replay of `crates/remote/adaptor-std/specs/interface/std_bound_listener_contract.qnt` on real sockets, with the
//! listener over `std::net` and the one over Tokio (#3832, #3896).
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
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
  task::{Context, Wake, Waker},
  thread::{self, Thread},
};

use fraktor_remote::{StdRemoteBundle, TokioRemoteBundle};
use fraktor_remote_adaptor_std::{
  tcp::{stream::StdBoundListener, StdTcpListener},
  RecordingFlightRecorder,
};
use fraktor_remote_adaptor_tokio::tcp::{stream::TokioBoundListener, TokioTcpListener};
use fraktor_remote_port::tcp::{ConnectionAcceptor, RemoteTcpIncomingPort, RemoteTcpListenerPort};
use fraktor_testkit_itf::replay::ReplayMode;
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};
use tokio::runtime::{Builder, Runtime};

use super::{
  super::remote_tls::{drive, drive_broken_watched, patience, replay_cached, Picks, Replayed, Watch},
  eventually,
  node::{settings, HOST},
  outbound_replay::Variant,
  reset, Adaptor,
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

type Order = Box<dyn FnOnce() + Send>;

/// The connections that the listener has handed out. A connection that is dropped is reset, and the peer could notice
/// that before its `connect` comes back.
#[derive(Default)]
struct Accepted {
  count: AtomicUsize,
  open: Mutex<Vec<Box<dyn RemoteTcpIncomingPort>>>,
  /// Keeps the acceptor busy with the next connection, for as long as the walk may send another order.
  orders: Mutex<Option<Receiver<Order>>>,
}

struct Keeping(Arc<Accepted>);

impl ConnectionAcceptor for Keeping {
  fn accepted(&self, connection: Box<dyn RemoteTcpIncomingPort>) {
    self.0.open.lock().expect("no test panics with the connections").push(connection);
    let orders = self.0.orders.lock().expect("no test panics with the orders").take();
    self.0.count.fetch_add(1, Ordering::SeqCst);
    orders.into_iter().flatten().for_each(|order| order());
  }
}

struct Listener(Box<dyn RemoteTcpListenerPort>);

type Unbinding = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Calls `unbind`, and tells whether its future is ready at once.
fn call_unbind(listener: Arc<Listener>, told: &Sender<(Unbinding, bool)>) {
  let mut unbinding = listener.0.unbind();
  drop(listener);
  let is_ready = unbinding.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_ready();
  // The walk has gone on without a call that comes back too late.
  match told.send((unbinding, is_ready)) {
    | Ok(()) | Err(_) => {},
  }
}

struct Unparks(Thread);

impl Wake for Unparks {
  fn wake(self: Arc<Self>) {
    self.0.unpark();
  }
}

/// The calls of `unbind` that wait, and those that have their answer.
#[derive(Default)]
struct Calls {
  asked: AtomicUsize,
  answers: AtomicUsize,
}

impl Calls {
  /// Counts the answer on a thread that only the listener can wake.
  fn wait_for(self: &Arc<Self>, mut unbinding: Unbinding) {
    self.asked.fetch_add(1, Ordering::SeqCst);
    let calls = Arc::clone(self);
    thread::spawn(move || {
      let waker = Waker::from(Arc::new(Unparks(thread::current())));
      while unbinding.as_mut().poll(&mut Context::from_waker(&waker)).is_pending() {
        thread::park();
      }
      calls.asked.fetch_sub(1, Ordering::SeqCst);
      calls.answers.fetch_add(1, Ordering::SeqCst);
    });
  }
}

/// One listener with its peers.
struct Walk {
  listener: Option<Arc<Listener>>,
  address: SocketAddr,
  accepted: Arc<Accepted>,
  /// While the acceptor is busy.
  orders: Option<Sender<Order>>,
  calls: Arc<Calls>,
  refusals: usize,
  peers: Vec<TcpStream>,
}

impl Walk {
  fn new(adaptor: Adaptor, runtime: &Runtime) -> Self {
    let (recorder, settings) = (Arc::new(RecordingFlightRecorder::new()), settings(false, |_| {}));
    let (listener, address): (Box<dyn RemoteTcpListenerPort>, _) = match adaptor {
      | Adaptor::Std => {
        let config = StdRemoteBundle::bind_config(HOST, 0, &settings).expect("bind config");
        let listener = StdTcpListener::bind(&config, &*recorder).expect("bind");
        let address = listener.local_addr();
        (Box::new(StdBoundListener::new(listener, recorder)), address)
      },
      | Adaptor::Tokio => {
        let config = TokioRemoteBundle::bind_config(HOST, 0, &settings).expect("bind config");
        let listener = runtime.block_on(TokioTcpListener::bind(&config, &*recorder)).expect("bind");
        let address = listener.local_addr();
        (Box::new(TokioBoundListener::new(listener, recorder, runtime.handle().clone())), address)
      },
    };
    Self {
      listener: Some(Arc::new(Listener(listener))),
      address,
      accepted: Arc::default(),
      orders: None,
      calls: Arc::default(),
      refusals: 0,
      peers: Vec::new(),
    }
  }

  const fn listener(&self) -> &Arc<Listener> {
    self.listener.as_ref().expect("a listener that is not dropped")
  }

  fn listen(&mut self) {
    let listens = self.listener().0.listen(Box::new(Keeping(Arc::clone(&self.accepted))));
    self.refusals += usize::from(listens.is_err());
  }

  fn connect(&mut self) {
    self.peers.push(TcpStream::connect(self.address).expect("a connection"));
  }

  /// Connects a peer whose connection keeps the acceptor busy.
  fn occupy_acceptor(&mut self) {
    let (sender, orders) = channel();
    *self.accepted.orders.lock().expect("no test panics with the orders") = Some(orders);
    self.orders = Some(sender);
    self.connect();
  }

  fn order(&self, order: impl FnOnce() + Send + 'static) {
    let orders = self.orders.as_ref().expect("a busy acceptor");
    orders.send(Box::new(order)).expect("the acceptor takes orders");
  }

  /// Closes the connections, which would keep the address from another listener on some systems.
  fn close_connections(&self) {
    self.accepted.open.lock().expect("no test panics with the connections").clear();
  }

  /// Unbinds on another thread, because a listener that does not let go of its thread never comes back.
  fn unbind(&self, has_descriptors: bool) {
    self.close_connections();
    let (listener, (told, tells)) = (Arc::clone(self.listener()), channel());
    let taken = if has_descriptors { Vec::new() } else { take_every_descriptor() };
    thread::spawn(move || call_unbind(listener, &told));
    self.hear(&tells);
    if self.orders.is_none() {
      eventually("`unbind` waits, although the acceptor is idle", || self.calls.asked.load(Ordering::SeqCst) == 0);
    }
    drop(taken);
  }

  fn unbind_from_acceptor(&self) {
    self.close_connections();
    let (listener, (told, tells)) = (Arc::clone(self.listener()), channel());
    self.order(move || call_unbind(listener, &told));
    self.hear(&tells);
  }

  /// Counts a call that comes back, as one that waits or as one with its answer.
  fn hear(&self, tells: &Receiver<(Unbinding, bool)>) {
    match tells.recv_timeout(patience()) {
      | Ok((_, true)) => {
        self.calls.answers.fetch_add(1, Ordering::SeqCst);
      },
      | Ok((unbinding, false)) => self.calls.wait_for(unbinding),
      | Err(_) => {},
    }
  }

  /// A busy acceptor drops the listener itself, as one with the last reference to its transport does.
  fn drop_listener(&mut self, has_descriptors: bool) {
    self.close_connections();
    let listener = self.listener.take().and_then(Arc::into_inner).expect("the only reference");
    if self.orders.is_some() {
      let (dropped, drops) = channel();
      self.order(move || {
        drop(listener);
        dropped.send(()).expect("the walk waits");
      });
      return drops.recv_timeout(patience()).expect("the drop does not wait for its own thread");
    }
    let taken = if has_descriptors { Vec::new() } else { take_every_descriptor() };
    drop(listener);
    drop(taken);
  }

  fn observer(&self) -> impl Fn() -> Value + use<> {
    let (accepted, address) = (Arc::clone(&self.accepted), self.address);
    let (calls, refusals) = (Arc::clone(&self.calls), self.refusals);
    move || {
      json!({ "state": {
        "accepted": accepted.count.load(Ordering::SeqCst),
        "asked": calls.asked.load(Ordering::SeqCst),
        "answers": calls.answers.load(Ordering::SeqCst),
        "refusals": refusals,
        "isAddressTaken": TcpListener::bind(address).is_err(),
      } })
    }
  }
}

impl Drop for Walk {
  /// The walk looks at the listener, and not at the ends of its peers. A busy acceptor would keep the drop of its
  /// listener waiting.
  fn drop(&mut self) {
    self.orders = None;
    self.peers.drain(..).for_each(reset);
  }
}

/// Rust drops the fields in this order. The runtime comes last, because it carries the listener of the walk.
struct Harness {
  walk: Option<Walk>,
  adaptor: Adaptor,
  runtime: Runtime,
}

impl Harness {
  fn new(adaptor: Adaptor) -> Self {
    // An acceptor that is busy leaves no thread to the listener.
    let runtime = Builder::new_multi_thread().worker_threads(1).enable_all().build().expect("runtime");
    Self { walk: None, adaptor, runtime }
  }

  const fn walk(&self) -> &Walk {
    self.walk.as_ref().expect("a walk")
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    if matches!(action, "init" | "bindAnother") {
      self.walk = Some(Walk::new(self.adaptor, &self.runtime));
      return;
    }
    let walk = self.walk.as_mut().expect("a walk");
    match action {
      | "listen" | "listenAgain" | "listenTooLate" | "mutantForgetWaiting" => walk.listen(),
      | "connect" => walk.connect(),
      | "occupyAcceptor" => walk.occupy_acceptor(),
      | "releaseAcceptor" => walk.orders = None,
      | "unbind" => walk.unbind(picked_descriptors(picks)),
      | "unbindAgain" | "mutantUnbindKeepsAddress" | "mutantAnswerSecondCallerEarly" => walk.unbind(true),
      | "unbindFromAcceptor" | "mutantAnswerAcceptorEarly" => walk.unbind_from_acceptor(),
      | "mutantUnbindHangs" => walk.unbind(false),
      | "dropListener" => walk.drop_listener(picked_descriptors(picks)),
      | "mutantDropLeaks" => walk.drop_listener(false),
      | "mutantForgetAsked" => {
        walk.drop_listener(true);
        walk.orders = None;
      },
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
    test_name: format!("bound_listener {step}"),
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

fn assert_matches_the_spec(adaptor: Adaptor, mode: ReplayMode) {
  let expected = [
    "bindAnother",
    "connect",
    "dropListener",
    "init",
    "listen",
    "listenAgain",
    "listenTooLate",
    "occupyAcceptor",
    "releaseAcceptor",
    "unbind",
    "unbindAgain",
    "unbindFromAcceptor",
  ];
  let (driver, log) = drive("step", Harness::new(adaptor));
  let outcome = if mode == ReplayMode::Cache {
    replay_cached(driver, "std_bound_listener_contract/step")
  } else {
    run_test(driver, config("step", WALKS))
  };
  assert_eq!(log.assert_followed(outcome), expected.map(str::to_owned).into());
}

/// Each row breaks one rule. Every walk of it that parts from the code must do so at the action that breaks the
/// rule, and only on what the rule governs. The first two are the listener before #3832, and the next two the ones
/// before #3896.
fn assert_rejects_each_mutant(adaptor: Adaptor, mode: ReplayMode) {
  let rows: [(&str, &[&str]); 7] = [
    ("UnbindHangs", &["state.answers", "state.isAddressTaken"]),
    ("DropLeaks", &["state.isAddressTaken"]),
    ("AnswerSecondCallerEarly", &["state.asked", "state.answers"]),
    ("AnswerAcceptorEarly", &["state.asked", "state.answers"]),
    ("ForgetAsked", &["state.asked", "state.answers"]),
    ("UnbindKeepsAddress", &["state.isAddressTaken"]),
    ("ForgetWaiting", &["state.accepted"]),
  ];
  for (name, governed) in rows {
    let (step, action) = (format!("mutantStep{name}"), format!("mutant{name}"));
    let (driver, log) = drive_broken_watched(&step, Harness::new(adaptor), &action, governed);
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
  alone("std_bound_listener_matches_quint_spec", || assert_matches_the_spec(Adaptor::Std, mode_of_the_run()));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_bound_listener_rejects_each_mutant() {
  alone("std_bound_listener_rejects_each_mutant", || assert_rejects_each_mutant(Adaptor::Std, mode_of_the_run()));
}

#[test]
fn std_bound_listener_matches_the_cached_walks() {
  alone("std_bound_listener_matches_the_cached_walks", || assert_matches_the_spec(Adaptor::Std, ReplayMode::Cache));
}

#[test]
fn std_bound_listener_rejects_each_cached_mutant() {
  alone("std_bound_listener_rejects_each_cached_mutant", || {
    assert_rejects_each_mutant(Adaptor::Std, ReplayMode::Cache)
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tokio_bound_listener_matches_quint_spec() {
  alone("tokio_bound_listener_matches_quint_spec", || assert_matches_the_spec(Adaptor::Tokio, mode_of_the_run()));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tokio_bound_listener_rejects_each_mutant() {
  alone("tokio_bound_listener_rejects_each_mutant", || assert_rejects_each_mutant(Adaptor::Tokio, mode_of_the_run()));
}

#[test]
fn tokio_bound_listener_matches_the_cached_walks() {
  alone("tokio_bound_listener_matches_the_cached_walks", || assert_matches_the_spec(Adaptor::Tokio, ReplayMode::Cache));
}

#[test]
fn tokio_bound_listener_rejects_each_cached_mutant() {
  alone("tokio_bound_listener_rejects_each_cached_mutant", || {
    assert_rejects_each_mutant(Adaptor::Tokio, ReplayMode::Cache)
  });
}
