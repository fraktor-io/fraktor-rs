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
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/InteractionPatternsTest.java`.
//!
//! Covers all 5 upstream cases. The Java `AbstractBehavior` samples are modeled
//! with `ExtensibleBehavior`, and `CompletionStage<Done>` with a Rust future
//! yielding `Result<Done, String>`. `askWithStatusExample` and
//! `askInActorWithStatusExample` ask without a status in the original too, and
//! assert nothing there ("no assert but should at least throw if completely
//! broken"). The ports assert the outcome that the samples print or log. The
//! samples that no upstream case runs are not ported here; most of them have a
//! case in `interaction_patterns_spec.rs`.

use std::{
  future::{ready, Future},
  pin::Pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal},
  context::ActorContext,
  pattern::AskPattern,
  timer::TimerScheduler,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestKitSettings,
};

fn dilated(duration: Duration) -> Duration {
  TestKitSettings::new().dilated(duration)
}

struct PrintMe {
  message: String,
}

// InteractionPatternsTest.java L46-61: Samples.Printer
fn printer() -> Behavior<PrintMe> {
  Behaviors::setup(|_| {
    Behaviors::receive(|context, print_me: PrintMe| {
      context.log().info(&print_me.message);
      Behaviors::same()
    })
  })
}

// `InteractionPatternsTest.fireAndForgetSample`
// (InteractionPatternsTest.java:743-759).
#[test]
fn fire_and_forget_sample() {
  let system = ActorSystem::new(printer(), "printer-sample-system", Arc::new(ChannelBoundary::new()));
  attach_wait_driver(system.classic());
  let printer_ref: ActorRef<PrintMe> = system.guardian().clone();

  printer_ref.tell(PrintMe { message: "message 1".to_owned() });
  printer_ref.tell(PrintMe { message: "message 2".to_owned() });

  system.terminate();
  system.when_terminated().await_result(dilated(Duration::from_secs(5)));
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum BuncherCommand {
  ExcitingMessage(String),
  Timeout,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Batch {
  messages: Vec<BuncherCommand>,
}

const TIMER_KEY: &str = "buncher-timer";

// InteractionPatternsTest.java L181-286: Samples.Buncher
struct Buncher {
  timers: TimerScheduler<BuncherCommand>,
  target: ActorRef<Batch>,
  after: Duration,
  max_size: usize,
}

impl Buncher {
  fn create(target: ActorRef<Batch>, after: Duration, max_size: usize) -> Behavior<BuncherCommand> {
    Behaviors::with_timers(move |timers| Self::idle(Arc::new(Self { timers, target: target.clone(), after, max_size })))
  }

  fn idle(buncher: Arc<Self>) -> Behavior<BuncherCommand> {
    Behaviors::receive_message(move |message: BuncherCommand| {
      buncher
        .timers
        .start_single_timer(TIMER_KEY, BuncherCommand::Timeout, buncher.after)
        .expect("the scheduler takes the timer");
      let buncher = Arc::clone(&buncher);
      Behaviors::setup(move |_| {
        Behavior::from_extensible(Arc::new(ActiveBuncher {
          buncher: Arc::clone(&buncher),
          buffer: Mutex::new(vec![message.clone()]),
        }))
      })
    })
  }

  fn send_batch(buncher: &Arc<Self>, messages: Vec<BuncherCommand>) -> Behavior<BuncherCommand> {
    buncher.target.tell(Batch { messages });
    Self::idle(Arc::clone(buncher))
  }
}

// InteractionPatternsTest.java L253-285: Samples.Buncher.Active
struct ActiveBuncher {
  buncher: Arc<Buncher>,
  buffer: Mutex<Vec<BuncherCommand>>,
}

impl ExtensibleBehavior<BuncherCommand> for ActiveBuncher {
  fn receive(
    &self,
    _context: &mut dyn ActorContext<BuncherCommand>,
    message: BuncherCommand,
  ) -> Result<Behavior<BuncherCommand>, ActorError> {
    let mut buffer = self.buffer.lock().expect("lock buffer").clone();
    if message == BuncherCommand::Timeout {
      return Ok(Buncher::send_batch(&self.buncher, buffer));
    }
    buffer.push(message);
    if buffer.len() == self.buncher.max_size {
      self.buncher.timers.cancel(TIMER_KEY);
      return Ok(Buncher::send_batch(&self.buncher, buffer));
    }
    *self.buffer.lock().expect("lock buffer") = buffer;
    Ok(Behaviors::same())
  }

  fn receive_signal(
    &self,
    _context: &mut dyn ActorContext<BuncherCommand>,
    _signal: &Signal,
  ) -> Result<Behavior<BuncherCommand>, ActorError> {
    Ok(Behaviors::unhandled())
  }
}

// `InteractionPatternsTest.timers` (InteractionPatternsTest.java:761-773).
#[test]
fn timers() {
  let kit = ActorTestKit::new("InteractionPatternsTest");
  let probe: TestProbe<Batch> = kit.create_test_probe();
  let buncher =
    kit.spawn_named(Buncher::create(probe.actor_ref().clone(), dilated(Duration::from_secs(1)), 10), "batcher");

  let msg_one = BuncherCommand::ExcitingMessage("one".to_owned());
  let msg_two = BuncherCommand::ExcitingMessage("two".to_owned());
  buncher.tell(msg_one.clone());
  buncher.tell(msg_two.clone());
  probe.expect_no_message();
  probe.expect_message_within(Duration::from_secs(2), Batch { messages: vec![msg_one, msg_two] });
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Done;

type UpdateFuture = Pin<Box<dyn Future<Output = Result<Done, String>> + Send>>;

trait CustomerDataAccess: Send + Sync {
  fn update(&self, customer: Customer) -> UpdateFuture;
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Customer {
  id: String,
  version: i64,
  name: String,
  address: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum OperationResult {
  UpdateSuccess(String),
  UpdateFailure { id: String, reason: String },
}

enum Command {
  Update { customer: Customer, reply_to: ActorRef<OperationResult> },
  WrappedUpdateResult { result: OperationResult, reply_to: ActorRef<OperationResult> },
}

const MAX_OPERATIONS_IN_PROGRESS: usize = 10;

struct CustomerRepository {
  data_access: Arc<dyn CustomerDataAccess>,
  operations_in_progress: AtomicUsize,
}

impl CustomerRepository {
  fn create(data_access: Arc<dyn CustomerDataAccess>) -> Behavior<Command> {
    Behaviors::setup(move |_context| {
      Behavior::from_extensible(Arc::new(Self {
        data_access: Arc::clone(&data_access),
        operations_in_progress: AtomicUsize::new(0),
      }))
    })
  }

  fn on_update(
    &self,
    context: &mut dyn ActorContext<Command>,
    customer: Customer,
    reply_to: ActorRef<OperationResult>,
  ) -> Behavior<Command> {
    if self.operations_in_progress.load(Ordering::SeqCst) == MAX_OPERATIONS_IN_PROGRESS {
      reply_to.tell(OperationResult::UpdateFailure {
        id: customer.id,
        reason: format!("Max {MAX_OPERATIONS_IN_PROGRESS} concurrent operations supported"),
      });
    } else {
      self.operations_in_progress.fetch_add(1, Ordering::SeqCst);
      let id = customer.id.clone();
      let future_result = self.data_access.update(customer);
      context.pipe_to_self(future_result, move |result| match result {
        | Ok(_) => Command::WrappedUpdateResult { result: OperationResult::UpdateSuccess(id), reply_to },
        | Err(reason) => Command::WrappedUpdateResult {
          result: OperationResult::UpdateFailure { id, reason: reason.to_string() },
          reply_to,
        },
      });
    }
    Behaviors::same()
  }

  fn on_update_result(&self, result: OperationResult, reply_to: ActorRef<OperationResult>) -> Behavior<Command> {
    self.operations_in_progress.fetch_sub(1, Ordering::SeqCst);
    reply_to.tell(result);
    Behaviors::same()
  }
}

impl ExtensibleBehavior<Command> for CustomerRepository {
  fn receive(
    &self,
    context: &mut dyn ActorContext<Command>,
    command: Command,
  ) -> Result<Behavior<Command>, ActorError> {
    let next = match command {
      | Command::Update { customer, reply_to } => self.on_update(context, customer, reply_to),
      | Command::WrappedUpdateResult { result, reply_to } => self.on_update_result(result, reply_to),
    };
    Ok(next)
  }

  fn receive_signal(
    &self,
    _context: &mut dyn ActorContext<Command>,
    _signal: &Signal,
  ) -> Result<Behavior<Command>, ActorError> {
    Ok(Behaviors::same())
  }
}

struct SuccessfulCustomerDataAccess;

impl CustomerDataAccess for SuccessfulCustomerDataAccess {
  fn update(&self, _customer: Customer) -> UpdateFuture {
    Box::pin(ready(Ok(Done)))
  }
}

// `InteractionPatternsTest.testPipeToSelf`
// (InteractionPatternsTest.java:775-798).
#[test]
fn test_pipe_to_self() {
  let kit = ActorTestKit::new("InteractionPatternsTest");
  let data_access: Arc<dyn CustomerDataAccess> = Arc::new(SuccessfulCustomerDataAccess);
  let repository = kit.spawn(CustomerRepository::create(data_access));
  let probe: TestProbe<OperationResult> = kit.create_test_probe();

  repository.tell(Command::Update {
    customer: Customer {
      id: "123".to_owned(),
      version: 1,
      name: "Alice".to_owned(),
      address: "Fairy tail road 7".to_owned(),
    },
    reply_to: probe.actor_ref().clone(),
  });

  match probe.receive_message() {
    | OperationResult::UpdateSuccess(id) => assert_eq!(id, "123"),
    | other => panic!("expected UpdateSuccess, got {other:?}"),
  }
}

struct GiveMeCookies {
  count: u32,
  reply_to: ActorRef<CookieReply>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CookieReply {
  Cookies { count: u32 },
  InvalidRequest { reason: String },
}

// InteractionPatternsTest.java L545-576: StandaloneAskSample.CookieFabric
struct CookieFabric;

impl CookieFabric {
  fn create() -> Behavior<GiveMeCookies> {
    Behaviors::setup(|_| Behavior::from_extensible(Arc::new(Self)))
  }
}

impl ExtensibleBehavior<GiveMeCookies> for CookieFabric {
  fn receive(
    &self,
    _context: &mut dyn ActorContext<GiveMeCookies>,
    request: GiveMeCookies,
  ) -> Result<Behavior<GiveMeCookies>, ActorError> {
    let reply = if request.count >= 5 {
      CookieReply::InvalidRequest { reason: "Too many cookies.".to_owned() }
    } else {
      CookieReply::Cookies { count: request.count }
    };
    request.reply_to.tell(reply);
    Ok(Behaviors::same())
  }

  fn receive_signal(
    &self,
    _context: &mut dyn ActorContext<GiveMeCookies>,
    _signal: &Signal,
  ) -> Result<Behavior<GiveMeCookies>, ActorError> {
    Ok(Behaviors::unhandled())
  }
}

// InteractionPatternsTest.java L584-603: NotShown.askAndPrint
fn ask_for_cookies<T: Send + 'static>(system: &ActorSystem<T>, cookie_fabric: &ActorRef<GiveMeCookies>) -> CookieReply {
  let timeout = dilated(Duration::from_secs(3));
  AskPattern::ask(cookie_fabric, timeout, system.scheduler().as_ref(), |reply_to| GiveMeCookies { count: 3, reply_to })
    .await_result(timeout)
}

// `InteractionPatternsTest.askWithStatusExample`
// (InteractionPatternsTest.java:800-807).
#[test]
fn ask_with_status_example() {
  let kit = ActorTestKit::new("InteractionPatternsTest");
  let cookie_fabric = kit.spawn(CookieFabric::create());

  assert_eq!(ask_for_cookies(kit.system(), &cookie_fabric), CookieReply::Cookies { count: 3 });
}

#[derive(Clone)]
struct OpenThePodBayDoorsPlease {
  respond_to: ActorRef<HalResponse>,
}

struct HalResponse {
  message: String,
}

// InteractionPatternsTest.java L291-330: Samples.Hal
struct Hal;

impl Hal {
  fn create() -> Behavior<OpenThePodBayDoorsPlease> {
    Behaviors::setup(|_| Behavior::from_extensible(Arc::new(Self)))
  }
}

impl ExtensibleBehavior<OpenThePodBayDoorsPlease> for Hal {
  fn receive(
    &self,
    _context: &mut dyn ActorContext<OpenThePodBayDoorsPlease>,
    message: OpenThePodBayDoorsPlease,
  ) -> Result<Behavior<OpenThePodBayDoorsPlease>, ActorError> {
    message.respond_to.tell(HalResponse { message: "I'm sorry, Dave. I'm afraid I can't do that.".to_owned() });
    Ok(Behaviors::same())
  }

  fn receive_signal(
    &self,
    _context: &mut dyn ActorContext<OpenThePodBayDoorsPlease>,
    _signal: &Signal,
  ) -> Result<Behavior<OpenThePodBayDoorsPlease>, ActorError> {
    Ok(Behaviors::unhandled())
  }
}

struct AdaptedResponse {
  message: String,
}

// InteractionPatternsTest.java L332-405: Samples.Dave
struct Dave;

impl Dave {
  fn create(hal: ActorRef<OpenThePodBayDoorsPlease>) -> Behavior<AdaptedResponse> {
    Behaviors::setup(move |context: &mut dyn ActorContext<AdaptedResponse>| {
      let timeout = dilated(Duration::from_secs(3));
      context.ask(
        &hal,
        timeout,
        |respond_to| OpenThePodBayDoorsPlease { respond_to },
        |result: Result<HalResponse, _>| match result {
          | Ok(response) => AdaptedResponse { message: response.message },
          | Err(_) => AdaptedResponse { message: "Request failed".to_owned() },
        },
      );

      let request_id = 1;
      context.ask(
        &hal,
        timeout,
        |respond_to| OpenThePodBayDoorsPlease { respond_to },
        move |result: Result<HalResponse, _>| match result {
          | Ok(response) => AdaptedResponse { message: format!("{request_id}: {}", response.message) },
          | Err(_) => AdaptedResponse { message: format!("{request_id}: Request failed") },
        },
      );
      Behavior::from_extensible(Arc::new(Self))
    })
  }
}

impl ExtensibleBehavior<AdaptedResponse> for Dave {
  fn receive(
    &self,
    context: &mut dyn ActorContext<AdaptedResponse>,
    response: AdaptedResponse,
  ) -> Result<Behavior<AdaptedResponse>, ActorError> {
    context.log().info(&format!("Got response from HAL: {}", response.message));
    Ok(Behaviors::same())
  }

  fn receive_signal(
    &self,
    _context: &mut dyn ActorContext<AdaptedResponse>,
    _signal: &Signal,
  ) -> Result<Behavior<AdaptedResponse>, ActorError> {
    Ok(Behaviors::unhandled())
  }
}

// `InteractionPatternsTest.askInActorWithStatusExample`
// (InteractionPatternsTest.java:809-814).
#[test]
fn ask_in_actor_with_status_example() {
  let kit = ActorTestKit::new("InteractionPatternsTest");
  let hal = kit.spawn(Hal::create());

  LoggingTestKit::info("Got response from HAL: I'm sorry, Dave. I'm afraid I can't do that.").expect(
    kit.system(),
    || {
      LoggingTestKit::info("Got response from HAL: 1: I'm sorry, Dave. I'm afraid I can't do that.")
        .expect(kit.system(), || kit.spawn(Dave::create(hal)))
    },
  );
}
