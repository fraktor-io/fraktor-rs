// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/java/org/apache/pekko/actor/LoggingVariantActorsTest.java
//
// All 22 cases of the original are ported.
//
// - The original's actors extend `AbstractLoggingActorWith*` and
//   `UntypedAbstractLoggingActorWith*`: `ActorLogging` mixed with a stash or
//   with timers. The port has one `Actor` trait, so each `Abstract*` class and
//   its `UntypedAbstract*` twin, which behave the same, are one Rust type; each
//   case keeps its own test.
// - `ActorLogging.log()` is the actor's own adapter, `Logging(system, this)`.
//   The port creates the actors with `Props::diagnostic`, whose factory
//   receives the log bound to the actor's path. The actors keep the default
//   empty `mdc`, so the log is the plain `ActorLogging` one.
// - The stash mixins differ only in the message queue they require
//   (`RequiresMessageQueue`), which the port declares with
//   `Actor::mailbox_requirement`: a deque for `*WithStash`, an unbounded deque
//   for `*WithUnboundedStash`, and none for `*WithUnrestrictedStash`, which the
//   original gives `pekko.actor.mailbox.unbounded-deque-based` with
//   `withMailbox`. The stashed messages go back to the mailbox when the actor
//   restarts, as `StashSupport.preRestart` does; the port's executor does it
//   before `pre_restart`.
// - `throw new RuntimeException("restart requested")` is an `Err` from
//   `receive`, which the default supervisor restarts.
// - `new EventFilter(Logging.Info.class, system).startsWith(...)
//   .occurrences(n).intercept(...)` is `FraktorSpec::intercept` with
//   `EventFilter::info().start(...).with_occurrences(n)`.
// - The original's system takes `ActorWithBoundedStashSpec.testConf`, whose
//   dispatcher and mailbox entries none of these recipes name, and
//   `TestEventListener` as its logger, which `FraktorSpec` installs.
// - `expectMsg(max, ...)` dilates `max` in the testkit. `expectNoMessage(max)`
//   does not, so the port dilates its 500 milliseconds with the time factor.
//   The 200 milliseconds of the timer are the actors' own behaviour and stay
//   as they are.

use core::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    dispatch_settings::{MailboxRequirement, MailboxSemantics},
    logging::{LogLevel, LogPublisher},
    supervision::ActorError,
    Actor, ActorContext, DiagnosticActorLogging, Props,
  },
  message::Message,
};
use fraktor_testkit::{
  event_filter::EventFilter,
  fraktorspec::FraktorSpec,
  test_kit::{ReceiveWhile, TestProbe},
  test_kit_extension::TestTimeFactor,
};

const UNBOUNDED_DEQUE_BASED: &str = "pekko.actor.mailbox.unbounded-deque-based";

/// The `String` branch the six stash actors share.
struct StashAndLogging {
  count: i32,
  log: LogPublisher,
}

impl StashAndLogging {
  fn new(log: LogPublisher) -> Self {
    Self { count: 0, log }
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(&s) = message.downcast_ref::<&'static str>() else {
      context.unhandled(message);
      return Ok(());
    };
    if self.count < 0 {
      self.log.log(LogLevel::Info, "Replying with length of: {}", &[s]);
      context.sender().tell(s.len() as i32, context.self_ref());
    } else if self.count == 2 {
      context.unstash_all();
      self.count = -1;
    } else {
      context.stash()?;
      self.count += 1;
    }
    Ok(())
  }
}

/// `WithStashAndLogging` and `UntypedWithStashAndLogging`.
struct WithStashAndLogging(StashAndLogging);

impl Actor for WithStashAndLogging {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Deque)
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"fail") {
      return Err(ActorError::message("restart requested"));
    }
    self.0.receive(context, message)
  }
}

impl DiagnosticActorLogging for WithStashAndLogging {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.0.log
  }
}

/// `WithUnboundedStashAndLogging` and `UntypedWithUnboundedStashAndLogging`.
struct WithUnboundedStashAndLogging(StashAndLogging);

impl Actor for WithUnboundedStashAndLogging {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Semantics(MailboxSemantics::UnboundedDeque))
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.receive(context, message)
  }
}

impl DiagnosticActorLogging for WithUnboundedStashAndLogging {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.0.log
  }
}

/// `WithUnrestrictedStashAndLogging` and
/// `UntypedWithUnrestrictedStashAndLogging`.
struct WithUnrestrictedStashAndLogging(StashAndLogging);

impl Actor for WithUnrestrictedStashAndLogging {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.receive(context, message)
  }
}

impl DiagnosticActorLogging for WithUnrestrictedStashAndLogging {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.0.log
  }
}

/// `WithTimersAndLogging` and `UntypedWithTimersAndLogging`.
struct WithTimersAndLogging {
  reply_to: Option<ActorRef>,
  log: LogPublisher,
}

impl Actor for WithTimersAndLogging {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>() {
      | Some(&"tick") => {
        self.log.log::<&str>(LogLevel::Info, "Timer fired", &[]);
        self.reply_to().tell("done", context.self_ref());
      },
      | Some(&"cancel") => {
        self.log.log::<&str>(LogLevel::Info, "Cancelling timer", &[]);
        context.timers().cancel("key");
        self.reply_to().tell("cancelled", context.self_ref());
      },
      | Some(&s) => {
        self.log.log(LogLevel::Info, "Received: {}", &[s]);
        self.reply_to = Some(context.sender());
        context.timers().start_single_timer("key", Message::new("tick"), Duration::from_millis(200))?;
      },
      | None => context.unhandled(message),
    }
    Ok(())
  }
}

impl WithTimersAndLogging {
  fn reply_to(&self) -> &ActorRef {
    self.reply_to.as_ref().expect("a String other than tick and cancel came first")
  }
}

impl DiagnosticActorLogging for WithTimersAndLogging {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }
}

/// `LogAccessorCheck`, an `AbstractLoggingActorWithStash`.
struct LogAccessorCheck {
  log: LogPublisher,
}

impl Actor for LogAccessorCheck {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Deque)
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"check") {
      // `assertNotNull(log())` holds by type.
      assert!(self.log.is_info_enabled());
      context.sender().tell("ok", context.self_ref());
    } else {
      context.unhandled(message);
    }
    Ok(())
  }
}

impl DiagnosticActorLogging for LogAccessorCheck {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }
}

/// `UntypedLogAccessorCheck`, an `UntypedAbstractLoggingActorWithTimers`.
struct UntypedLogAccessorCheck {
  log: LogPublisher,
}

impl Actor for UntypedLogAccessorCheck {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"check") {
      // `assertNotNull(log())` and `assertNotNull(getTimers())` hold by type:
      // `timers()` returns a reference.
      let _timers = context.timers();
      assert!(self.log.is_info_enabled());
      context.sender().tell("ok", context.self_ref());
    } else {
      context.unhandled(message);
    }
    Ok(())
  }
}

impl DiagnosticActorLogging for UntypedLogAccessorCheck {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }
}

fn with_stash() -> Props {
  Props::diagnostic(|log| WithStashAndLogging(StashAndLogging::new(log)))
}

fn with_unbounded_stash() -> Props {
  Props::diagnostic(|log| WithUnboundedStashAndLogging(StashAndLogging::new(log)))
}

fn with_unrestricted_stash() -> Props {
  Props::diagnostic(|log| WithUnrestrictedStashAndLogging(StashAndLogging::new(log)))
    .with_mailbox(UNBOUNDED_DEQUE_BASED)
}

fn with_timers() -> Props {
  Props::diagnostic(|log| WithTimersAndLogging { reply_to: None, log })
}

fn three_seconds() -> Duration {
  Duration::from_secs(3)
}

/// `testStashFunctionality`.
fn test_stash_functionality(spec: &mut FraktorSpec, props: Props) {
  let actor = spec.system_mut().actor_of(props);
  let mut probe = TestProbe::new(spec.system_mut());
  probe.send(&actor, "Hello");
  probe.send(&actor, "Hello2");
  probe.send(&actor, "Hello12");
  assert_eq!(probe.expect_msg_type::<i32>(), 5);
  assert_eq!(probe.expect_msg_type::<i32>(), 6);
}

fn test_stash(props: Props) {
  let mut spec = FraktorSpec::new("LoggingVariantActorsTest");
  test_stash_functionality(&mut spec, props);
  spec.terminate();
}

fn test_timer(props: Props) {
  let mut spec = FraktorSpec::new("LoggingVariantActorsTest");
  let actor = spec.system_mut().actor_of(props);
  let mut probe = TestProbe::new(spec.system_mut());
  probe.send(&actor, "start");
  probe.expect_msg_within(three_seconds(), &"done");
  spec.terminate();
}

fn test_cancel_timer(props: Props) {
  let mut spec = FraktorSpec::new("LoggingVariantActorsTest");
  let actor = spec.system_mut().actor_of(props);
  let mut probe = TestProbe::new(spec.system_mut());
  probe.send(&actor, "start");
  probe.send(&actor, "cancel");
  probe.expect_msg_within(three_seconds(), &"cancelled");
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(500)));
  spec.terminate();
}

fn test_stash_log_events(props: Props) {
  let mut spec = FraktorSpec::new("LoggingVariantActorsTest");
  let filter = EventFilter::info().start("Replying with length of").with_occurrences(2);
  spec.intercept(&filter, |spec| test_stash_functionality(spec, props));
  spec.terminate();
}

fn test_timer_log_events(props: Props) {
  let mut spec = FraktorSpec::new("LoggingVariantActorsTest");
  let filter = EventFilter::info().start("Timer fired").with_occurrences(1);
  spec.intercept(&filter, |spec| {
    let actor = spec.system_mut().actor_of(props);
    let mut probe = TestProbe::new(spec.system_mut());
    probe.send(&actor, "start");
    probe.expect_msg_within(three_seconds(), &"done");
  });
  spec.terminate();
}

fn test_unstash_on_restart(props: Props) {
  let mut spec = FraktorSpec::new("LoggingVariantActorsTest");
  let actor = spec.system_mut().actor_of(props);
  let mut probe = TestProbe::new(spec.system_mut());
  probe.send(&actor, "Hello");
  probe.send(&actor, "fail");
  probe.send(&actor, "Hello2");
  probe.send(&actor, "Hello12");
  // `expectMsg(10 seconds, 5)`: one message within the dilated ten seconds.
  let replies = probe.receive_while(ReceiveWhile::new().max(Duration::from_secs(10)).messages(1), |message| {
    message.downcast_ref::<i32>().copied()
  });
  assert_eq!(replies, [5]);
  spec.terminate();
}

fn test_accessor(props: Props) {
  let mut spec = FraktorSpec::new("LoggingVariantActorsTest");
  let actor = spec.system_mut().actor_of(props);
  let mut probe = TestProbe::new(spec.system_mut());
  probe.send(&actor, "check");
  probe.expect_msg_within(three_seconds(), &"ok");
  spec.terminate();
}

// --- stash functional tests ---

// "mustSupportStashWithLogging"
#[test]
fn must_support_stash_with_logging() {
  test_stash(with_stash());
}

// "mustSupportUntypedStashWithLogging"
#[test]
fn must_support_untyped_stash_with_logging() {
  test_stash(with_stash());
}

// "mustSupportUnboundedStashWithLogging"
#[test]
fn must_support_unbounded_stash_with_logging() {
  test_stash(with_unbounded_stash());
}

// "mustSupportUntypedUnboundedStashWithLogging"
#[test]
fn must_support_untyped_unbounded_stash_with_logging() {
  test_stash(with_unbounded_stash());
}

// "mustSupportUnrestrictedStashWithLogging"
#[test]
fn must_support_unrestricted_stash_with_logging() {
  test_stash(with_unrestricted_stash());
}

// "mustSupportUntypedUnrestrictedStashWithLogging"
#[test]
fn must_support_untyped_unrestricted_stash_with_logging() {
  test_stash(with_unrestricted_stash());
}

// --- timer functional tests ---

// "mustSupportTimersWithLogging"
#[test]
fn must_support_timers_with_logging() {
  test_timer(with_timers());
}

// "mustSupportUntypedTimersWithLogging"
#[test]
fn must_support_untyped_timers_with_logging() {
  test_timer(with_timers());
}

// "mustCancelTimerWithLogging"
#[test]
fn must_cancel_timer_with_logging() {
  test_cancel_timer(with_timers());
}

// "mustCancelUntypedTimerWithLogging"
#[test]
fn must_cancel_untyped_timer_with_logging() {
  test_cancel_timer(with_timers());
}

// --- logging event assertions for all variants ---

// "mustEmitLogEventsFromStashVariant"
#[test]
fn must_emit_log_events_from_stash_variant() {
  test_stash_log_events(with_stash());
}

// "mustEmitLogEventsFromUntypedStashVariant"
#[test]
fn must_emit_log_events_from_untyped_stash_variant() {
  test_stash_log_events(with_stash());
}

// "mustEmitLogEventsFromUnboundedStashVariant"
#[test]
fn must_emit_log_events_from_unbounded_stash_variant() {
  test_stash_log_events(with_unbounded_stash());
}

// "mustEmitLogEventsFromUntypedUnboundedStashVariant"
#[test]
fn must_emit_log_events_from_untyped_unbounded_stash_variant() {
  test_stash_log_events(with_unbounded_stash());
}

// "mustEmitLogEventsFromUnrestrictedStashVariant"
#[test]
fn must_emit_log_events_from_unrestricted_stash_variant() {
  test_stash_log_events(with_unrestricted_stash());
}

// "mustEmitLogEventsFromUntypedUnrestrictedStashVariant"
#[test]
fn must_emit_log_events_from_untyped_unrestricted_stash_variant() {
  test_stash_log_events(with_unrestricted_stash());
}

// "mustEmitLogEventsFromTimerVariant"
#[test]
fn must_emit_log_events_from_timer_variant() {
  test_timer_log_events(with_timers());
}

// "mustEmitLogEventsFromUntypedTimerVariant"
#[test]
fn must_emit_log_events_from_untyped_timer_variant() {
  test_timer_log_events(with_timers());
}

// --- stash restart behavior (unstash on preRestart) ---

// "mustUnstashOnRestartForStashVariant"
#[test]
fn must_unstash_on_restart_for_stash_variant() {
  test_unstash_on_restart(with_stash());
}

// "mustUnstashOnRestartForUntypedStashVariant"
#[test]
fn must_unstash_on_restart_for_untyped_stash_variant() {
  test_unstash_on_restart(with_stash());
}

// --- log adapter accessibility ---

// "mustProvideLogAccessor"
#[test]
fn must_provide_log_accessor() {
  test_accessor(Props::diagnostic(|log| LogAccessorCheck { log }));
}

// "mustProvideLogAndTimersAccessors"
#[test]
fn must_provide_log_and_timers_accessors() {
  test_accessor(Props::diagnostic(|log| UntypedLogAccessorCheck { log }));
}
