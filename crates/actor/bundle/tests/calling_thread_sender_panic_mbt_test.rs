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

//! Replays `specs/interface/calling_thread_sender_panic_contract.qnt` against a real `ActorSystem`
//! without a failure catcher (#2658).

use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers};
use fraktor_actor_kernel::kernel::message::Message;
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

const SPEC: &str = "specs/interface/calling_thread_sender_panic_contract.qnt";
const CALLING_THREAD: &str = "calling-thread-mbt";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Context {
  ExternalSender,
  SystemActor,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum OptContext {
  None,
  Some(Context),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  system_open: bool,
  lock_held: bool,
  panic_reached_sender: bool,
  last_context: OptContext,
}

struct PanicOnce {
  should_panic: Arc<AtomicBool>,
  received: Arc<AtomicUsize>,
}

impl Actor for PanicOnce {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> std::result::Result<(), ActorError> {
    assert!(!self.should_panic.swap(false, Ordering::AcqRel), "calling-thread panic");
    self.received.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }
}

struct ForwardingSender(ActorRef);
impl Actor for ForwardingSender {
  fn receive(&mut self, _: &mut ActorContext<'_>, msg: Message) -> std::result::Result<(), ActorError> {
    self.0.tell(msg, self.0.no_sender());
    Ok(())
  }
}

struct CallingThreadSenderPanicDriver {
  close_on_external_mutant: bool,
  system: Option<ActorSystem>,
  target: Option<ActorRef>,
  sender_actor: Option<ActorRef>,
  should_panic: Arc<AtomicBool>,
  received: Arc<AtomicUsize>,
  system_open: bool,
  lock_held: bool,
  panic_reached_sender: bool,
  last_context: OptContext,
}

impl CallingThreadSenderPanicDriver {
  fn new(close_on_external_mutant: bool) -> Self {
    Self {
      close_on_external_mutant,
      system: None,
      target: None,
      sender_actor: None,
      should_panic: Arc::new(AtomicBool::new(false)),
      received: Arc::new(AtomicUsize::new(0)),
      system_open: true,
      lock_held: false,
      panic_reached_sender: false,
      last_context: OptContext::None,
    }
  }

  fn reset(&mut self) {
    let calling_thread = DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread };
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(Dispatchers::new(vec![calling_thread]));
    let mut system = ActorSystem::with_setup("CallingThreadPanicMbt", Arc::new(ChannelBoundary::new()), setup);
    self.should_panic = Arc::new(AtomicBool::new(false));
    self.received = Arc::new(AtomicUsize::new(0));
    let sp = Arc::clone(&self.should_panic);
    let rec = Arc::clone(&self.received);
    let target = system.actor_of(
      Props::new(move || PanicOnce { should_panic: Arc::clone(&sp), received: Arc::clone(&rec) })
        .with_dispatcher(CALLING_THREAD),
    );
    let target_for_sender = target.clone();
    let sender_actor = system.actor_of(Props::new(move || ForwardingSender(target_for_sender.clone())));
    system.run_until_idle();
    self.target = Some(target);
    self.sender_actor = Some(sender_actor);
    self.system = Some(system);
    self.system_open = true;
    self.lock_held = false;
    self.panic_reached_sender = false;
    self.last_context = OptContext::None;
  }
}

impl State<CallingThreadSenderPanicDriver> for ModelState {
  fn from_driver(driver: &CallingThreadSenderPanicDriver) -> Result<Self> {
    Ok(Self {
      system_open: driver.system_open,
      lock_held: driver.lock_held,
      panic_reached_sender: driver.panic_reached_sender,
      last_context: driver.last_context,
    })
  }
}

impl Driver for CallingThreadSenderPanicDriver {
  type State = ModelState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => self.reset(),
      | "panicFromExternalSender" => {
        self.should_panic.store(true, Ordering::Release);
        let target = self.target.as_ref().expect("initialized");
        let panicked = panic::catch_unwind(AssertUnwindSafe(|| {
          target.tell("boom", target.no_sender());
        }));
        self.panic_reached_sender = panicked.is_err();
        let system = self.system.as_ref().expect("initialized");
        self.system_open = !system.when_terminated().is_completed() && !self.close_on_external_mutant;
        self.lock_held = false;
        self.last_context = OptContext::Some(Context::ExternalSender);
      },
      | "panicFromSystemActor" => {
        self.should_panic.store(true, Ordering::Release);
        let sender = self.sender_actor.as_ref().expect("initialized");
        sender.tell("boom", sender.no_sender());
        let system = self.system.as_mut().expect("initialized");
        let panicked = panic::catch_unwind(AssertUnwindSafe(|| {
          system.run_until_idle();
        }));
        self.panic_reached_sender = panicked.is_err();
        self.system_open = !system.when_terminated().is_completed();
        self.lock_held = false;
        self.last_context = OptContext::Some(Context::SystemActor);
      },
      | "sendAfterRecovery" => {
        let target = self.target.as_ref().expect("initialized").clone();
        let before = self.received.load(Ordering::Acquire);
        thread::spawn(move || {
          target.tell("ok", target.no_sender());
        })
        .join()
        .map_err(|_| std::io::Error::other("sender thread panicked after recovery"))?;
        if self.received.load(Ordering::Acquire) != before + 1 {
          return Err(std::io::Error::other("actor did not process message after recovery").into());
        }
        self.panic_reached_sender = false;
      },
      | other => return Err(std::io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_sender_panic_matches_quint_spec() {
  let config = Config {
    test_name: "calling_thread_sender_panic".into(),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some("calling_thread_sender_panic".into()),
      init: None,
      step: None,
      max_samples: Some(30),
      max_steps: Some(8),
      seed: "0x2658".into(),
    },
  };
  run_test(CallingThreadSenderPanicDriver::new(false), config)
    .expect("calling-thread sender panic must match Quint spec");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_sender_panic_rejects_system_closing_mutant() {
  let config = Config {
    test_name: "calling_thread_sender_panic_mutant".into(),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some("calling_thread_sender_panic".into()),
      init: None,
      step: None,
      max_samples: Some(30),
      max_steps: Some(8),
      seed: "0x2658".into(),
    },
  };
  let err = run_test(CallingThreadSenderPanicDriver::new(true), config)
    .expect_err("mutant closing system on external sender panic must diverge");
  let msg = format!("{err:?}");
  assert!(
    msg.contains("system_open") || msg.contains("systemOpen"),
    "expected system_open divergence on mutant, got: {msg}"
  );
}
