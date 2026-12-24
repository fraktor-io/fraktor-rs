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

//! Verifies that `AskFuture::pipe_to` and `TailChoppingRoutees` dispatch
//! results on a dispatcher rather than synchronously on the replying or
//! calling thread (#2609).

use std::num::NonZeroUsize;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::error::IllegalStateException;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Status};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const SYSTEM_NAME: &str = "PipeToDispatcher";
const ROUTER_DISPATCHER: &str = "router-dispatcher";

type Asker = Arc<Mutex<Option<ActorRef>>>;

fn dilated(millis: u64) -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_millis(millis))
}

fn system() -> ActorSystem {
  let default_thread = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).expect("one thread")));
  let router_thread = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).expect("one thread")));
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, default_thread, Throughput::new(5))
    .with_executor(ROUTER_DISPATCHER, router_thread, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup)
}

fn thread_reporter(system: &mut ActorSystem) -> (ActorRef, mpsc::Receiver<String>) {
  let (report, thread_names) = mpsc::channel();
  let report = Mutex::new(report);
  let recipient = system.function_ref("recipient", move |_sender: Option<&ActorRef>, _message: Message| {
    report.lock().expect("lock report").send(thread::current().name().unwrap_or("").to_string()).unwrap_or(());
  });
  (recipient, thread_names)
}

fn silent_responder(system: &mut ActorSystem) -> (ActorRef, Asker) {
  let asker = Asker::default();
  let kept = Arc::clone(&asker);
  let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| {
    *kept.lock().expect("lock asker") = sender.cloned();
  });
  (responder, asker)
}

fn reply(system: &ActorSystem, asker: &Asker) {
  let asker = asker.lock().expect("lock asker").take().expect("the question names its asker");
  asker.tell("answer", system.dead_letters());
}

fn assert_told_by_dispatcher(thread_names: &mpsc::Receiver<String>, dispatcher: &str) {
  let thread_name = thread_names.recv_timeout(dilated(5_000)).expect("the result arrives");
  let prefix = format!("{SYSTEM_NAME}-{dispatcher}-");
  assert!(thread_name.starts_with(&prefix), "expected prefix {prefix:?}, got {thread_name:?}");
}

#[test]
fn a_reply_after_pipe_to_is_sent_on_a_dispatcher() {
  let mut system = system();
  let (recipient, thread_names) = thread_reporter(&mut system);
  let (responder, asker) = silent_responder(&mut system);
  let question = responder.ask("question");
  question.pipe_to(recipient);
  reply(&system, &asker);
  assert_told_by_dispatcher(&thread_names, DEFAULT_DISPATCHER_ID);
}

#[test]
fn a_failure_after_pipe_to_is_sent_on_a_dispatcher() {
  let mut system = system();
  let (recipient, thread_names) = thread_reporter(&mut system);
  let (responder, asker) = silent_responder(&mut system);
  let question = responder.ask("question");
  question.pipe_to(recipient);
  let target = asker.lock().expect("lock asker").take().expect("asker present");
  target.tell(Status::failure(IllegalStateException::new("boom".into())), system.dead_letters());
  assert_told_by_dispatcher(&thread_names, DEFAULT_DISPATCHER_ID);
}

#[test]
fn a_reply_before_pipe_to_is_sent_on_a_dispatcher() {
  let mut system = system();
  let (recipient, thread_names) = thread_reporter(&mut system);
  let (responder, asker) = silent_responder(&mut system);
  let question = responder.ask("question");
  reply(&system, &asker);
  question.pipe_to(recipient);
  assert_told_by_dispatcher(&thread_names, DEFAULT_DISPATCHER_ID);
}

#[test]
fn an_expired_ask_is_sent_on_a_dispatcher() {
  let mut system = system();
  let (recipient, thread_names) = thread_reporter(&mut system);
  let (responder, _asker) = silent_responder(&mut system);
  let question = responder.ask_with_timeout("question", Timeout::new(dilated(100)));
  question.pipe_to(recipient);
  assert_told_by_dispatcher(&thread_names, DEFAULT_DISPATCHER_ID);
}

struct CapturingRoutee(Asker);

impl Actor for CapturingRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    *self.0.lock().expect("lock routee asker") = Some(context.sender());
    Ok(())
  }
}

#[test]
fn tail_chopping_winning_result_is_sent_on_router_dispatcher() {
  let mut system = system();
  let (asker_ref, thread_names) = thread_reporter(&mut system);
  let routee_asker = Asker::default();
  let captured = Arc::clone(&routee_asker);
  let config = RouterConfig::new(PoolKind::TailChopping { within: dilated(2_000), interval: dilated(200) }, 1);
  let props = Props::new(move || CapturingRoutee(Arc::clone(&captured)))
    .with_router(config)
    .with_dispatcher(ROUTER_DISPATCHER);
  let router = system.actor_of(props);
  router.tell("question", asker_ref);

  let deadline = std::time::Instant::now() + dilated(2_000);
  loop {
    if routee_asker.lock().expect("lock routee asker").is_some() {
      break;
    }
    assert!(std::time::Instant::now() < deadline, "routee did not receive question");
    thread::sleep(dilated(5));
  }

  reply(&system, &routee_asker);
  assert_told_by_dispatcher(&thread_names, ROUTER_DISPATCHER);
}
