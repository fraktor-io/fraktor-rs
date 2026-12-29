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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`.
//!
//! Covers all 10 upstream documentation samples (fire and forget, request
//! response, adapted response, scheduling messages to self, actor ask, actor
//! ask with status, per-session child, standalone ask, standalone ask with
//! status, and `pipeToSelf`).

use std::{
  any::Any,
  collections::HashMap,
  future::{ready, Future},
  pin::Pin,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::pattern::ErrorMessage;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  pattern::{AskPattern, StatusReply},
  timer::TimerScheduler,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, TestKitSettings};

fn dilated(duration: Duration) -> Duration {
  TestKitSettings::new().dilated(duration)
}

// --- Fire and forget ---

struct PrintMe {
  message: String,
}

fn printer_behavior() -> Behavior<PrintMe> {
  Behaviors::receive(|context, PrintMe { message }| {
    context.log().info(&message);
    Behaviors::same()
  })
}

// "The interaction patterns docs" must "contain a sample for fire and forget"
// (InteractionPatternsSpec.scala:48-76).
#[test]
fn contain_a_sample_for_fire_and_forget() {
  let system = ActorSystem::new(printer_behavior(), "fire-and-forget-sample", Arc::new(ChannelBoundary::new()));
  let printer: ActorRef<PrintMe> = system.guardian().clone();

  printer.tell(PrintMe { message: "message 1".to_owned() });
  printer.tell(PrintMe { message: "not message 2".to_owned() });

  let terminated = system.terminate();
  system.classic().downgrade().run_until_idle();
  assert!(terminated.is_completed(), "system must terminate cleanly");
}

// --- Request-Response ---

struct CookieRequest {
  query: String,
  reply_to: ActorRef<CookieResponse>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CookieResponse {
  result: String,
}

fn cookie_fabric_request_response() -> Behavior<CookieRequest> {
  Behaviors::receive_message(|CookieRequest { query, reply_to }| {
    reply_to.tell(CookieResponse { result: format!("Here are the cookies for [{query}]!") });
    Behaviors::same()
  })
}

// "The interaction patterns docs" must "contain a sample for request response"
// (InteractionPatternsSpec.scala:78-114).
#[test]
fn contain_a_sample_for_request_response() {
  let kit = ActorTestKit::new("InteractionPatternsSpec-request-response");
  let cookie_fabric = kit.spawn(cookie_fabric_request_response());
  let probe: TestProbe<CookieResponse> = kit.create_test_probe();

  cookie_fabric.tell(CookieRequest { query: "give me cookies".to_owned(), reply_to: probe.actor_ref().clone() });
  assert_eq!(
    probe.receive_message(),
    CookieResponse { result: "Here are the cookies for [give me cookies]!".to_owned() }
  );

  let fabric_for_ignore = cookie_fabric;
  kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<()>| {
    fabric_for_ignore.tell(CookieRequest {
      query: "don't send cookies back".to_owned(),
      reply_to: context.system().ignore_ref().unsafe_upcast::<CookieResponse>(),
    });
    Behaviors::empty()
  }));
  probe.expect_no_message();
}

// --- Adapted response ---

enum BackendRequest {
  StartTranslationJob { task_id: usize, site: String, reply_to: ActorRef<BackendResponse> },
}

enum BackendResponse {
  Started { task_id: usize },
  Progress { task_id: usize, progress: f64 },
  Completed { task_id: usize, result: String },
}

enum FrontendCommand {
  Translate { site: String, reply_to: ActorRef<String> },
  WrappedBackendResponse(BackendResponse),
}

fn frontend_active(
  backend: ActorRef<BackendRequest>,
  backend_response_mapper: ActorRef<BackendResponse>,
  in_progress: HashMap<usize, ActorRef<String>>,
  count: usize,
) -> Behavior<FrontendCommand> {
  Behaviors::receive(move |context, command| match command {
    | FrontendCommand::Translate { site, reply_to } => {
      let task_id = count + 1;
      backend.tell(BackendRequest::StartTranslationJob { task_id, site, reply_to: backend_response_mapper.clone() });
      let mut next_in_progress = in_progress.clone();
      next_in_progress.insert(task_id, reply_to);
      frontend_active(backend.clone(), backend_response_mapper.clone(), next_in_progress, task_id)
    },
    | FrontendCommand::WrappedBackendResponse(response) => match response {
      | BackendResponse::Started { task_id } => {
        context.log().info(&format!("Started {task_id}"));
        Behaviors::same()
      },
      | BackendResponse::Progress { task_id, progress } => {
        context.log().info(&format!("Progress {task_id}: {progress}"));
        Behaviors::same()
      },
      | BackendResponse::Completed { task_id, result } => {
        context.log().info(&format!("Completed {task_id}: {result}"));
        let mut next_in_progress = in_progress.clone();
        if let Some(reply_to) = next_in_progress.remove(&task_id) {
          reply_to.tell(result);
        }
        frontend_active(backend.clone(), backend_response_mapper.clone(), next_in_progress, count)
      },
    },
  })
}

fn frontend_behavior(backend: ActorRef<BackendRequest>) -> Behavior<FrontendCommand> {
  Behaviors::setup(move |context: &mut dyn ActorContext<FrontendCommand>| {
    let backend_response_mapper = context.message_adapter(FrontendCommand::WrappedBackendResponse);
    frontend_active(backend.clone(), backend_response_mapper, HashMap::new(), 0)
  })
}

// "The interaction patterns docs" must "contain a sample for adapted response"
// (InteractionPatternsSpec.scala:116-182).
#[test]
fn contain_a_sample_for_adapted_response() {
  let kit = ActorTestKit::new("InteractionPatternsSpec-adapted-response");
  let backend = kit.spawn(Behaviors::receive_message(|request| match request {
    | BackendRequest::StartTranslationJob { task_id, site, reply_to } => {
      reply_to.tell(BackendResponse::Started { task_id });
      reply_to.tell(BackendResponse::Progress { task_id, progress: 0.25 });
      reply_to.tell(BackendResponse::Progress { task_id, progress: 0.50 });
      reply_to.tell(BackendResponse::Progress { task_id, progress: 0.75 });
      reply_to.tell(BackendResponse::Completed { task_id, result: format!("{site}sv/") });
      Behaviors::same()
    },
  }));

  let frontend = kit.spawn(frontend_behavior(backend));
  let probe: TestProbe<String> = kit.create_test_probe();
  frontend.tell(FrontendCommand::Translate {
    site: "https://pekko.apache.org/docs/".to_owned(),
    reply_to: probe.actor_ref().clone(),
  });
  probe.expect_message("https://pekko.apache.org/docs/sv/".to_owned());
}

// --- Scheduling messages to self (timers) ---

#[derive(Clone, Debug, PartialEq, Eq)]
enum BuncherCommand {
  ExcitingMessage(String),
  Timeout,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Batch {
  messages: Vec<BuncherCommand>,
}

const BUNCHER_TIMER_KEY: &str = "buncher-timer";

struct BuncherConfig {
  timers: TimerScheduler<BuncherCommand>,
  target: ActorRef<Batch>,
  after: Duration,
  max_size: usize,
}

impl Clone for BuncherConfig {
  fn clone(&self) -> Self {
    Self { timers: self.timers.clone(), target: self.target.clone(), after: self.after, max_size: self.max_size }
  }
}

fn buncher_idle(config: BuncherConfig) -> Behavior<BuncherCommand> {
  Behaviors::receive_message(move |message| {
    config
      .timers
      .start_single_timer(BUNCHER_TIMER_KEY, BuncherCommand::Timeout, config.after)
      .expect("the scheduler takes the timer");
    buncher_active(config.clone(), vec![message])
  })
}

fn buncher_active(config: BuncherConfig, buffer: Vec<BuncherCommand>) -> Behavior<BuncherCommand> {
  Behaviors::receive_message(move |message| match message {
    | BuncherCommand::Timeout => {
      config.target.tell(Batch { messages: buffer.clone() });
      buncher_idle(config.clone())
    },
    | other => {
      let mut new_buffer = buffer.clone();
      new_buffer.push(other);
      if new_buffer.len() == config.max_size {
        config.timers.cancel(BUNCHER_TIMER_KEY);
        config.target.tell(Batch { messages: new_buffer });
        buncher_idle(config.clone())
      } else {
        buncher_active(config.clone(), new_buffer)
      }
    },
  })
}

fn buncher_behavior(target: ActorRef<Batch>, after: Duration, max_size: usize) -> Behavior<BuncherCommand> {
  Behaviors::with_timers(move |timers: TimerScheduler<BuncherCommand>| {
    buncher_idle(BuncherConfig { timers, target: target.clone(), after, max_size })
  })
}

// "The interaction patterns docs" must "contain a sample for scheduling messages to self"
// (InteractionPatternsSpec.scala:186-242).
#[test]
fn contain_a_sample_for_scheduling_messages_to_self() {
  let kit = ActorTestKit::new("InteractionPatternsSpec-timers");
  let probe: TestProbe<Batch> = kit.create_test_probe();
  let buncher = kit.spawn(buncher_behavior(probe.actor_ref().clone(), dilated(Duration::from_secs(1)), 10));

  buncher.tell(BuncherCommand::ExcitingMessage("one".to_owned()));
  buncher.tell(BuncherCommand::ExcitingMessage("two".to_owned()));
  probe.expect_no_message();
  probe.expect_message_within(
    Duration::from_secs(2),
    Batch {
      messages: vec![
        BuncherCommand::ExcitingMessage("one".to_owned()),
        BuncherCommand::ExcitingMessage("two".to_owned()),
      ],
    },
  );
}

// --- Actor ask ---

#[derive(Clone, Debug)]
enum HalCommand {
  OpenThePodBayDoorsPlease { reply_to: ActorRef<HalResponse> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct HalResponse {
  message: String,
}

enum DaveCommand {
  AdaptedResponse(String),
}

fn hal_behavior() -> Behavior<HalCommand> {
  Behaviors::receive_message(|command| match command {
    | HalCommand::OpenThePodBayDoorsPlease { reply_to } => {
      reply_to.tell(HalResponse { message: "I'm sorry, Dave. I'm afraid I can't do that.".to_owned() });
      Behaviors::same()
    },
  })
}

fn dave_behavior(hal: ActorRef<HalCommand>) -> Behavior<DaveCommand> {
  Behaviors::setup(move |context: &mut dyn ActorContext<DaveCommand>| {
    let timeout = dilated(Duration::from_secs(3));
    context.ask(
      &hal,
      timeout,
      |reply_to| HalCommand::OpenThePodBayDoorsPlease { reply_to },
      |result| match result {
        | Ok(HalResponse { message }) => DaveCommand::AdaptedResponse(message),
        | Err(_) => DaveCommand::AdaptedResponse("Request failed".to_owned()),
      },
    );

    let request_id = 1;
    context.ask(
      &hal,
      timeout,
      |reply_to| HalCommand::OpenThePodBayDoorsPlease { reply_to },
      move |result| match result {
        | Ok(HalResponse { message }) => DaveCommand::AdaptedResponse(format!("{request_id}: {message}")),
        | Err(_) => DaveCommand::AdaptedResponse(format!("{request_id}: Request failed")),
      },
    );

    Behaviors::receive(|context, command| match command {
      | DaveCommand::AdaptedResponse(message) => {
        context.log().info(&format!("Got response from hal: {message}"));
        Behaviors::same()
      },
    })
  })
}

// "The interaction patterns docs" must "contain a sample for ask"
// (InteractionPatternsSpec.scala:244-309).
#[test]
fn contain_a_sample_for_ask() {
  let kit = ActorTestKit::new("InteractionPatternsSpec-ask");
  let monitor: TestProbe<HalCommand> = kit.create_test_probe();
  let hal = kit.spawn(Behaviors::monitor(monitor.actor_ref().clone(), hal_behavior()));
  kit.spawn(dave_behavior(hal));

  let HalCommand::OpenThePodBayDoorsPlease { .. } = monitor.receive_message();
  let HalCommand::OpenThePodBayDoorsPlease { .. } = monitor.receive_message();
}

// --- Actor ask with status ---

#[derive(Clone, Debug)]
enum HalStatusCommand {
  OpenThePodBayDoorsPlease { reply_to: ActorRef<StatusReply<String>> },
}

fn hal_status_behavior() -> Behavior<HalStatusCommand> {
  Behaviors::receive_message(|command| match command {
    | HalStatusCommand::OpenThePodBayDoorsPlease { reply_to } => {
      reply_to.tell(StatusReply::error_message("I'm sorry, Dave. I'm afraid I can't do that."));
      Behaviors::same()
    },
  })
}

fn dave_status_behavior(hal: ActorRef<HalStatusCommand>) -> Behavior<DaveCommand> {
  Behaviors::setup(move |context: &mut dyn ActorContext<DaveCommand>| {
    let timeout = dilated(Duration::from_secs(3));
    context.ask_with_status(
      &hal,
      timeout,
      |reply_to| HalStatusCommand::OpenThePodBayDoorsPlease { reply_to },
      |result| match result {
        | Ok(message) => DaveCommand::AdaptedResponse(message),
        | Err(err) => {
          if let Some(error_message) = err.downcast_ref::<ErrorMessage>() {
            DaveCommand::AdaptedResponse(format!("Request denied: {}", error_message.message()))
          } else {
            DaveCommand::AdaptedResponse("Request failed".to_owned())
          }
        },
      },
    );

    Behaviors::receive(|context, command| match command {
      | DaveCommand::AdaptedResponse(message) => {
        context.log().info(&format!("Got response from hal: {message}"));
        Behaviors::same()
      },
    })
  })
}

// "The interaction patterns docs" must "contain a sample for outside ask with status"
// (InteractionPatternsSpec.scala:311-364).
#[test]
fn contain_a_sample_for_outside_ask_with_status() {
  let kit = ActorTestKit::new("InteractionPatternsSpec-ask-with-status");
  let monitor: TestProbe<HalStatusCommand> = kit.create_test_probe();
  let hal = kit.spawn(Behaviors::monitor(monitor.actor_ref().clone(), hal_status_behavior()));
  kit.spawn(dave_status_behavior(hal));

  let HalStatusCommand::OpenThePodBayDoorsPlease { .. } = monitor.receive_message();
}

// --- Per-session child ---

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Keys;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Wallet;

struct GetKeys {
  _whose_keys: String,
  reply_to: ActorRef<Keys>,
}

struct GetWallet {
  _whose_wallet: String,
  reply_to: ActorRef<Wallet>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ReadyToLeaveHome {
  who: String,
  keys: Keys,
  wallet: Wallet,
}

enum HomeCommand {
  LeaveHome { who: String, reply_to: ActorRef<ReadyToLeaveHome> },
}

fn prepare_to_leave_home(
  who_is_leaving: String,
  reply_to: ActorRef<ReadyToLeaveHome>,
  key_cabinet: ActorRef<GetKeys>,
  drawer: ActorRef<GetWallet>,
) -> Behavior<Box<dyn Any + Send>> {
  Behaviors::setup(move |context: &mut dyn ActorContext<Box<dyn Any + Send>>| {
    key_cabinet
      .tell(GetKeys { _whose_keys: who_is_leaving.clone(), reply_to: context.self_ref().unsafe_upcast::<Keys>() });
    drawer.tell(GetWallet {
      _whose_wallet: who_is_leaving.clone(),
      reply_to: context.self_ref().unsafe_upcast::<Wallet>(),
    });

    let state: Arc<Mutex<(Option<Keys>, Option<Wallet>)>> = Arc::new(Mutex::new((None, None)));
    let who = who_is_leaving.clone();
    let reply_to = reply_to.clone();
    Behaviors::receive_message(move |message: Box<dyn Any + Send>| {
      let mut guard = state.lock().expect("lock session state");
      let matched = match message.downcast::<Wallet>() {
        | Ok(wallet) => {
          guard.1 = Some(*wallet);
          true
        },
        | Err(message) => match message.downcast::<Keys>() {
          | Ok(keys) => {
            guard.0 = Some(*keys);
            true
          },
          | Err(_) => false,
        },
      };
      if !matched {
        drop(guard);
        return Behaviors::unhandled();
      }
      if let (Some(keys), Some(wallet)) = (guard.0, guard.1) {
        drop(guard);
        reply_to.tell(ReadyToLeaveHome { who: who.clone(), keys, wallet });
        Behaviors::stopped()
      } else {
        Behaviors::same()
      }
    })
  })
}

fn home_behavior() -> Behavior<HomeCommand> {
  Behaviors::setup(|context: &mut dyn ActorContext<HomeCommand>| {
    let key_cabinet = context.spawn(
      Behaviors::receive_message(|GetKeys { reply_to, .. }| {
        reply_to.tell(Keys);
        Behaviors::same()
      }),
      "key-cabinet",
    );
    let drawer = context.spawn(
      Behaviors::receive_message(|GetWallet { reply_to, .. }| {
        reply_to.tell(Wallet);
        Behaviors::same()
      }),
      "drawer",
    );

    Behaviors::receive(move |context, command| match command {
      | HomeCommand::LeaveHome { who, reply_to } => {
        let name = format!("leaving-{who}");
        context.spawn(prepare_to_leave_home(who, reply_to, key_cabinet.clone(), drawer.clone()), &name);
        Behaviors::same()
      },
    })
  })
}

// "The interaction patterns docs" must "contain a sample for per session child"
// (InteractionPatternsSpec.scala:366-460).
#[test]
fn contain_a_sample_for_per_session_child() {
  let kit = ActorTestKit::new("InteractionPatternsSpec-per-session-child");
  let requester: TestProbe<ReadyToLeaveHome> = kit.create_test_probe();

  let home = kit.spawn_named(home_behavior(), "home");
  home.tell(HomeCommand::LeaveHome { who: "Bobby".to_owned(), reply_to: requester.actor_ref().clone() });
  requester.expect_message(ReadyToLeaveHome { who: "Bobby".to_owned(), keys: Keys, wallet: Wallet });
}

// --- Standalone ask from outside the actor system ---

struct GiveMeCookies {
  count: i32,
  reply_to: ActorRef<CookieJarReply>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CookieJarReply {
  Cookies(i32),
  InvalidRequest(String),
}

fn standalone_cookie_fabric() -> Behavior<GiveMeCookies> {
  Behaviors::receive_message(|message: GiveMeCookies| {
    if message.count >= 5 {
      message.reply_to.tell(CookieJarReply::InvalidRequest("Too many cookies.".to_owned()));
    } else {
      message.reply_to.tell(CookieJarReply::Cookies(message.count));
    }
    Behaviors::same()
  })
}

// "The interaction patterns docs" must "contain a sample for ask from outside the actor system"
// (InteractionPatternsSpec.scala:462-528).
#[test]
fn contain_a_sample_for_ask_from_outside_the_actor_system() {
  let kit = ActorTestKit::new("InteractionPatternsSpec-standalone-ask");
  let cookie_fabric = kit.spawn(standalone_cookie_fabric());
  let scheduler = kit.system().scheduler();
  let wait = dilated(Duration::from_secs(3));

  let result =
    AskPattern::ask(&cookie_fabric, wait, scheduler.as_ref(), |reply_to| GiveMeCookies { count: 3, reply_to });
  assert_eq!(result.await_result(wait), CookieJarReply::Cookies(3));

  let second =
    AskPattern::ask(&cookie_fabric, wait, scheduler.as_ref(), |reply_to| GiveMeCookies { count: 3, reply_to });
  let cookies = match second.await_result(wait) {
    | CookieJarReply::Cookies(count) => Ok(count),
    | CookieJarReply::InvalidRequest(reason) => Err(reason),
  };
  assert_eq!(cookies, Ok(3));
}

// --- Standalone ask with status from outside the actor system ---

struct GiveMeCookiesWithStatus {
  count: i32,
  reply_to: ActorRef<StatusReply<Cookies>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Cookies(i32);

fn standalone_cookie_fabric_with_status() -> Behavior<GiveMeCookiesWithStatus> {
  Behaviors::receive_message(|message: GiveMeCookiesWithStatus| {
    if message.count >= 5 {
      message.reply_to.tell(StatusReply::error_message("Too many cookies."));
    } else {
      message.reply_to.tell(StatusReply::success(Cookies(message.count)));
    }
    Behaviors::same()
  })
}

// "The interaction patterns docs" must "contain a sample for ask with status from outside the actor system"
// (InteractionPatternsSpec.scala:530-592).
#[test]
fn contain_a_sample_for_ask_with_status_from_outside_the_actor_system() {
  let kit = ActorTestKit::new("InteractionPatternsSpec-standalone-ask-status");
  let cookie_fabric = kit.spawn(standalone_cookie_fabric_with_status());
  let scheduler = kit.system().scheduler();
  let wait = dilated(Duration::from_secs(3));

  let result = AskPattern::ask_with_status(&cookie_fabric, wait, scheduler.as_ref(), |reply_to| {
    GiveMeCookiesWithStatus { count: 3, reply_to }
  });
  assert_eq!(result.await_result(wait), Cookies(3));

  let second = AskPattern::ask_with_status(&cookie_fabric, wait, scheduler.as_ref(), |reply_to| {
    GiveMeCookiesWithStatus { count: 3, reply_to }
  });
  let cookies = second.try_await_result(wait).expect("ask_with_status must succeed");
  assert_eq!(cookies, Cookies(3));
}

// --- pipeToSelf ---

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Done;

type UpdateFuture = Pin<Box<dyn Future<Output = Result<Done, String>> + Send>>;

trait CustomerDataAccess: Send + Sync {
  fn update(&self, value: Customer) -> UpdateFuture;
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Customer {
  id: String,
  version: i64,
  name: String,
  address: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum UpdateResult {
  UpdateSuccess(String),
  UpdateFailure { id: String, reason: String },
}

enum Command {
  Update { value: Customer, reply_to: ActorRef<UpdateResult> },
  WrappedUpdateResult { result: UpdateResult, reply_to: ActorRef<UpdateResult> },
}

const MAX_OPERATIONS_IN_PROGRESS: usize = 10;

fn customer_repository(data_access: Arc<dyn CustomerDataAccess>) -> Behavior<Command> {
  next(data_access, 0)
}

fn next(data_access: Arc<dyn CustomerDataAccess>, operations_in_progress: usize) -> Behavior<Command> {
  Behaviors::receive(move |context, command| match command {
    | Command::Update { value, reply_to } => {
      if operations_in_progress == MAX_OPERATIONS_IN_PROGRESS {
        reply_to.tell(UpdateResult::UpdateFailure {
          id: value.id,
          reason: format!("Max {MAX_OPERATIONS_IN_PROGRESS} concurrent operations supported"),
        });
        Behaviors::same()
      } else {
        let id = value.id.clone();
        let future_result = data_access.update(value);
        context.pipe_to_self(future_result, move |result| match result {
          | Ok(_) => Command::WrappedUpdateResult { result: UpdateResult::UpdateSuccess(id), reply_to },
          | Err(reason) => Command::WrappedUpdateResult {
            result: UpdateResult::UpdateFailure { id, reason: reason.to_string() },
            reply_to,
          },
        });
        next(Arc::clone(&data_access), operations_in_progress + 1)
      }
    },
    | Command::WrappedUpdateResult { result, reply_to } => {
      reply_to.tell(result);
      next(Arc::clone(&data_access), operations_in_progress - 1)
    },
  })
}

struct SuccessfulCustomerDataAccess;

impl CustomerDataAccess for SuccessfulCustomerDataAccess {
  fn update(&self, _value: Customer) -> UpdateFuture {
    Box::pin(ready(Ok(Done)))
  }
}

// "InteractionPatternsSpec" must "contain a sample for pipeToSelf"
// (InteractionPatternsSpec.scala:594-656).
#[test]
fn contain_a_sample_for_pipe_to_self() {
  let kit = ActorTestKit::new("InteractionPatternsSpec");
  let data_access: Arc<dyn CustomerDataAccess> = Arc::new(SuccessfulCustomerDataAccess);
  let repository = kit.spawn(customer_repository(data_access));
  let probe: TestProbe<UpdateResult> = kit.create_test_probe();

  repository.tell(Command::Update {
    value: Customer {
      id: "123".to_owned(),
      version: 1,
      name: "Alice".to_owned(),
      address: "Fairy tail road 7".to_owned(),
    },
    reply_to: probe.actor_ref().clone(),
  });

  probe.expect_message(UpdateResult::UpdateSuccess("123".to_owned()));
}
