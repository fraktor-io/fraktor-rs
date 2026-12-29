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

//! Ports Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/actor/ActorMailboxSpec.scala`.
//!
//! The tests from `queue_types_are_told_apart` on are the 33 cases of the
//! original. The tests before them, and the Quint replay, check the
//! selection rules of `Mailboxes` beyond those cases.

use std::{
  borrow::Cow,
  marker::PhantomData,
  sync::{mpsc, Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{
  CapacityLimit, DispatchSettings, MailboxDefinition, MailboxKind, MailboxRequirement, MailboxSemantics, PushTimeout,
};
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::{
  message_queue::{BoundedQueue, ControlMessage, MessageQueue, MessageQueueFactory},
  DispatcherConfig, DispatcherKind, Dispatchers, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_port::sync::LockFactory;

use fraktor_actor_kernel::kernel::actor::logging::LoggersSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State as QuintState, Step as QuintStep,
};
use std::mem;
const DEFAULT: &str = "pekko.actor.default-mailbox";
const BOUNDED: &str = "pekko.actor.mailbox.bounded-queue-based";
const UNBOUNDED_DEQUE: &str = "pekko.actor.mailbox.unbounded-deque-based";
const BOUNDED_DEQUE: &str = "pekko.actor.mailbox.bounded-deque-based";
const BOUNDED_CONTROL: &str = "pekko.actor.mailbox.bounded-control-aware-queue-based";
const UNBOUNDED_CONTROL: &str = "pekko.actor.mailbox.unbounded-control-aware-queue-based";
const MAILBOX_SELECTION_SPEC: &str = "../kernel/specs/interface/mailbox_selection_contract.qnt";
const MAILBOX_SELECTION_SEED: &str = "0x696";
const MAILBOX_SELECTION_CASES: usize = 32;

type Received = Arc<Mutex<Vec<&'static str>>>;

struct Control;
impl ControlMessage for Control {}

struct MailboxProbe(usize);
struct StashProbe(mpsc::Sender<bool>);

trait QueueNeed {
  const REQUIREMENT: Option<MailboxRequirement>;
}

struct AnyQueue;
impl QueueNeed for AnyQueue {
  const REQUIREMENT: Option<MailboxRequirement> = None;
}

struct Bounded;
impl QueueNeed for Bounded {
  const REQUIREMENT: Option<MailboxRequirement> = Some(MailboxRequirement::Semantics(MailboxSemantics::Bounded));
}

struct Unbounded;
impl QueueNeed for Unbounded {
  const REQUIREMENT: Option<MailboxRequirement> = Some(MailboxRequirement::Semantics(MailboxSemantics::Unbounded));
}

struct BoundedControl;
impl QueueNeed for BoundedControl {
  const REQUIREMENT: Option<MailboxRequirement> =
    Some(MailboxRequirement::Semantics(MailboxSemantics::BoundedControlAware));
}

struct UnboundedControl;
impl QueueNeed for UnboundedControl {
  const REQUIREMENT: Option<MailboxRequirement> =
    Some(MailboxRequirement::Semantics(MailboxSemantics::UnboundedControlAware));
}

struct Deque;
impl QueueNeed for Deque {
  const REQUIREMENT: Option<MailboxRequirement> = Some(MailboxRequirement::Deque);
}

struct ControlAware;
impl QueueNeed for ControlAware {
  const REQUIREMENT: Option<MailboxRequirement> = Some(MailboxRequirement::ControlAware);
}

struct MissingBinding;
impl QueueNeed for MissingBinding {
  const REQUIREMENT: Option<MailboxRequirement> =
    Some(MailboxRequirement::Semantics(MailboxSemantics::Custom(Cow::Borrowed("no-binding"))));
}

struct Recorder<N> {
  received: Received,
  flushing: bool,
  need: PhantomData<fn() -> N>,
}

impl<N: QueueNeed> Actor for Recorder<N> {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    N::REQUIREMENT
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Control>() {
      self.received.lock().unwrap().push("control");
    } else if let Some(probe) = message.downcast_ref::<StashProbe>() {
      probe.0.send(context.stash().is_err()).unwrap();
    } else if let Some(&text) = message.downcast_ref::<&'static str>() {
      match text {
        | "stash" if !self.flushing => context.stash()?,
        | "flush" => {
          self.flushing = true;
          context.unstash_all();
        },
        | _ => self.received.lock().unwrap().push(text),
      }
    };
    Ok(())
  }
}

fn fixture() -> DispatchSettings {
  let mut settings = DispatchSettings::new();
  settings
    .define_mailbox(DEFAULT, MailboxDefinition::bounded(2, 0).with_push_timeout(PushTimeout::ZERO))
    .set_mailbox_kind(DEFAULT, MailboxKind::Unbounded)
    .set_dispatcher_mailbox_kind("unbounded", MailboxKind::Unbounded)
    .set_dispatcher_mailbox_kind("bounded-no-requirement", MailboxKind::Bounded)
    .set_dispatcher_mailbox_kind("requiring-bounded", MailboxKind::Bounded)
    .set_dispatcher_mailbox_requirement("requiring-bounded", MailboxSemantics::Bounded.into());
  settings
}

fn system(settings: DispatchSettings, dispatchers: Dispatchers) -> ActorSystem {
  let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(dispatchers).with_setup(
    LoggersSetup::defaults()
      .with_loggers(vec![fraktor_actor_kernel::kernel::actor::logging::LoggerSpec::standard_out_logger()]),
  );
  let system = ActorSystem::with_setup("ActorMailboxSpec", Arc::new(ChannelBoundary::new()), setup);
  system.register_control_message::<Control>();
  system
}

fn recorder<N: QueueNeed + 'static>() -> (Props, Received) {
  let received = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&received);
  let props = Props::new(move || Recorder::<N> { received: Arc::clone(&sink), flushing: false, need: PhantomData });
  (props, received)
}

fn assert_delivery<N: QueueNeed + 'static>(
  system: &mut ActorSystem,
  configure: impl FnOnce(Props) -> Props,
  expected: &[&str],
) {
  let (props, received) = recorder::<N>();
  let actor = system.try_actor_of(configure(props), None).expect("mailbox satisfies its requirements");
  assert_eq!(deliver(system, &actor, &received), expected);
}

fn deliver(system: &mut ActorSystem, actor: &ActorRef, received: &Mutex<Vec<&'static str>>) -> Vec<&'static str> {
  actor.tell("first", actor.clone());
  actor.tell(Control, actor.clone());
  actor.tell("last", actor.clone());
  system.run_until_idle();
  mem::take(&mut *received.lock().unwrap())
}

fn first_dead_letter(system: &mut ActorSystem, actor: &ActorRef, attempts: usize) -> usize {
  let first = Arc::new(Mutex::new(0));
  let observed = Arc::clone(&first);
  let collector = system.function_ref("mailbox-overflow", move |_: Option<&ActorRef>, message: Message| {
    if let Some(probe) =
      message.downcast_ref::<DeadLetter>().and_then(|letter| letter.message().downcast_ref::<MailboxProbe>())
    {
      let mut first = observed.lock().unwrap();
      if *first == 0 {
        *first = probe.0;
      }
    }
  });
  system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>());
  for position in 1..=attempts {
    actor.tell(MailboxProbe(position), actor.clone());
    if *first.lock().unwrap() != 0 {
      break;
    }
  }
  system.run_until_idle();
  let position = first.lock().unwrap();
  *position
}

fn first_stash_overflow(system: &mut ActorSystem, actor: &ActorRef, attempts: usize) -> usize {
  let (report, results) = mpsc::channel();
  for position in 1..=attempts {
    actor.tell(StashProbe(report.clone()), actor.clone());
    system.run_until_idle();
    if results.try_recv().expect("actor handled the stash attempt") {
      return position;
    }
  }
  0
}

#[test]
fn actor_requirements_select_the_reference_queues() {
  let mut settings = fixture();
  settings.define_dispatcher("capacity-only", MailboxDefinition::bounded(1, 0));
  let mut system = system(settings, Dispatchers::default());
  assert_delivery::<AnyQueue>(&mut system, |props| props, &["first", "control", "last"]);
  assert_delivery::<Bounded>(&mut system, |props| props.with_dispatcher("capacity-only"), &["first", "control"]);
  assert_delivery::<BoundedControl>(&mut system, |props| props, &["control", "first"]);
  assert_delivery::<UnboundedControl>(&mut system, |props| props, &["control", "first", "last"]);
}

#[test]
fn explicit_mailbox_and_dispatcher_choices_are_verified_in_priority_order() {
  let mut system = system(fixture(), Dispatchers::default());
  assert_delivery::<AnyQueue>(
    &mut system,
    |props| props.with_dispatcher("bounded-no-requirement").with_mailbox(UNBOUNDED_CONTROL),
    &["control", "first", "last"],
  );
  assert_delivery::<AnyQueue>(
    &mut system,
    |props| props.with_dispatcher("bounded-no-requirement"),
    &["first", "control"],
  );
  assert_delivery::<AnyQueue>(&mut system, |props| props.with_mailbox(BOUNDED_CONTROL), &["control", "first"]);
  assert_delivery::<Bounded>(
    &mut system,
    |props| props.with_dispatcher("unbounded").with_mailbox(BOUNDED),
    &["first", "control"],
  );
  assert_delivery::<Deque>(
    &mut system,
    |props| props.with_dispatcher("requiring-bounded").with_mailbox(BOUNDED_DEQUE),
    &["first", "control"],
  );
  let bounded = recorder::<Bounded>().0;
  let deque = recorder::<Deque>().0;
  for rejected in [
    bounded.clone().with_mailbox(UNBOUNDED_DEQUE),
    bounded.with_dispatcher("unbounded"),
    deque.clone().with_dispatcher("requiring-bounded").with_mailbox(UNBOUNDED_DEQUE),
    deque.with_dispatcher("requiring-bounded"),
  ] {
    assert!(matches!(system.actor_of_named(rejected, "candidate"), Err(ActorCreationError::Configuration(_))));
  }
  assert!(system.actor_of_named(Props::empty(), "candidate").is_ok());
}

#[test]
fn omitted_dispatcher_still_enforces_its_requirement() {
  let mut settings = fixture();
  // `EventStreamUnsubscriber` starts on `pekko.actor.internal-dispatcher`
  // (`EventStreamUnsubscriber.scala:82-90`), which falls back to
  // `defaultDispatcherConfig` (`Dispatchers.scala:225-232`). Give the internal
  // dispatcher a bounded mailbox kind so startup satisfies the inherited
  // `Bounded` requirement while `DEFAULT_DISPATCHER_ID` stays contradictory.
  settings
    .set_dispatcher_mailbox_kind(DEFAULT_DISPATCHER_ID, MailboxKind::Unbounded)
    .set_dispatcher_mailbox_requirement(DEFAULT_DISPATCHER_ID, MailboxSemantics::Bounded.into())
    .set_dispatcher_mailbox_kind(INTERNAL_DISPATCHER_ID, MailboxKind::Bounded);
  let mut system = system(settings, Dispatchers::default());
  assert_delivery::<AnyQueue>(&mut system, |props| props, &["first", "control"]);
  assert_delivery::<BoundedControl>(&mut system, |props| props, &["control", "first"]);
  let props = Props::empty().with_dispatcher(DEFAULT_DISPATCHER_ID);
  assert!(matches!(system.actor_of_named(props, "explicit"), Err(ActorCreationError::Configuration(_))));
}

// #2730: Pekko v2.0.0 `Dispatchers.config` (`Dispatchers.scala:225-232`) falls
// back every dispatcher's config to `defaultDispatcherConfig`, so
// `Mailboxes.getMailboxType` (`Mailboxes.scala:157-212`) inherits
// `mailbox-requirement` and `mailbox-type` from the default dispatcher when a
// dispatcher does not set its own.
#[test]
fn named_dispatcher_inherits_default_dispatcher_mailbox_requirement_and_kind() {
  let mut settings = fixture();
  settings
    .set_dispatcher_mailbox_requirement(DEFAULT_DISPATCHER_ID, MailboxSemantics::Bounded.into())
    .define_dispatcher("plain", MailboxDefinition::default())
    .set_dispatcher_mailbox_requirement("own-control", MailboxRequirement::ControlAware);
  let mut req_system = system(settings, Dispatchers::default());

  // `plain` sets no requirement, so it inherits `Bounded` from default-dispatcher.
  assert_delivery::<AnyQueue>(&mut req_system, |props| props.with_dispatcher("plain"), &["first", "control"]);
  // An actor requiring a deque on `plain` conflicts with the inherited `Bounded` requirement.
  let (deque_props, _) = recorder::<Deque>();
  assert!(matches!(
    req_system.actor_of_named(deque_props.with_dispatcher("plain"), "deque-on-plain"),
    Err(ActorCreationError::Configuration(_))
  ));
  // `own-control` sets its own requirement, which takes precedence over default-dispatcher.
  assert_delivery::<AnyQueue>(
    &mut req_system,
    |props| props.with_dispatcher("own-control"),
    &["control", "first", "last"],
  );

  // When the default dispatcher sets a non-default `mailbox-type`, `hasMailboxType`
  // is true for `plain`, so `Mailboxes.getMailboxType` calls `lookup("plain")`
  // (`Mailboxes.scala:168-192,227-237,272-278`). `Mailboxes.config("plain")` falls
  // back to `default-mailbox` (not `default-dispatcher`), so `plain` gets the
  // default mailbox (`Unbounded`) and refuses incompatible actor requirements,
  // while naming `DEFAULT_DISPATCHER_ID` or a dispatcher with its own kind uses
  // that kind.
  let mut kind_settings = fixture();
  kind_settings
    .set_dispatcher_mailbox_kind(DEFAULT_DISPATCHER_ID, MailboxKind::UnboundedControlAware)
    .define_dispatcher("plain", MailboxDefinition::default())
    .set_dispatcher_mailbox_kind("own-control", MailboxKind::UnboundedControlAware);
  let mut kind_system = system(kind_settings, Dispatchers::default());
  assert_delivery::<AnyQueue>(&mut kind_system, |props| props.with_dispatcher("plain"), &["first", "control", "last"]);
  let (deque_props, _) = recorder::<Deque>();
  assert!(matches!(
    kind_system.actor_of_named(deque_props.with_dispatcher("plain"), "deque-refused"),
    Err(ActorCreationError::Configuration(_))
  ));
  let (control_props, _) = recorder::<ControlAware>();
  assert!(matches!(
    kind_system.actor_of_named(control_props.with_dispatcher("plain"), "control-refused"),
    Err(ActorCreationError::Configuration(_))
  ));
  assert_delivery::<AnyQueue>(
    &mut kind_system,
    |props| props.with_dispatcher(DEFAULT_DISPATCHER_ID),
    &["control", "first", "last"],
  );
  assert_delivery::<AnyQueue>(
    &mut kind_system,
    |props| props.with_dispatcher("own-control"),
    &["control", "first", "last"],
  );
}

#[test]
fn actor_binding_can_fall_back_to_dispatcher_binding() {
  let mut settings = fixture();
  settings
    .set_dispatcher_mailbox_requirement("bounded", MailboxSemantics::Bounded.into())
    .alias_dispatcher("alias", "bounded")
    .bind_mailbox_requirement(MailboxSemantics::Bounded.into(), BOUNDED_DEQUE);
  let mut system = system(settings, Dispatchers::default());
  assert_delivery::<Deque>(&mut system, |props| props.with_dispatcher("alias"), &["first", "control"]);
  assert_delivery::<AnyQueue>(&mut system, |props| props.with_dispatcher("alias"), &["first", "control"]);
}

#[test]
fn an_invalid_actor_binding_is_reported_even_if_the_default_queue_would_fit() {
  let mut settings = fixture();
  settings.bind_mailbox_requirement(MailboxSemantics::Unbounded.into(), "absent");
  let mut system = system(settings, Dispatchers::default());
  let error = system.actor_of_named(recorder::<Unbounded>().0, "invalid").unwrap_err();
  assert!(matches!(error, ActorCreationError::Configuration(_)));
}

#[test]
fn stash_uses_a_deque_and_keeps_the_stash_capacity_from_props() {
  let mut settings = fixture();
  settings
    .define_mailbox(BOUNDED_DEQUE, MailboxDefinition::bounded(3, 1))
    .bind_mailbox_requirement(MailboxRequirement::Deque, BOUNDED_DEQUE)
    .define_dispatcher(DEFAULT_DISPATCHER_ID, MailboxDefinition::bounded(0, 2));
  let mut system = system(settings, Dispatchers::default());
  let (props, received) = recorder::<Deque>();
  let actor = system.try_actor_of(props, None).unwrap();
  for message in ["stash", "stash", "flush"] {
    actor.tell(message, actor.clone());
    system.run_until_idle();
  }
  for message in ["first", "second", "third", "overflow"] {
    actor.tell(message, actor.clone());
  }
  system.run_until_idle();
  assert_eq!(*received.lock().unwrap(), ["stash", "stash", "first", "second", "third"]);
}

struct SmallQueue;
impl MessageQueueFactory for SmallQueue {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(BoundedQueue::new(1, locks))
  }
}

#[test]
fn balancing_dispatcher_selects_a_queue_with_multiple_consumer_semantics() {
  let custom = MailboxSemantics::Custom(Cow::Borrowed("shared-bounded"));
  let mut settings = fixture();
  settings
    .set_dispatcher_mailbox_kind("balancing-bounded", MailboxKind::Bounded)
    .set_dispatcher_mailbox_requirement("balancing-custom", custom.clone().into())
    .set_mailbox_kind("small", MailboxKind::Custom(Arc::new(SmallQueue), custom.clone()))
    .bind_mailbox_requirement(custom.into(), "small")
    .declare_custom_mailbox_requirements("shared-bounded", vec![MailboxRequirement::MultipleConsumer]);
  let dispatchers = Dispatchers::new(
    ["balancing", "balancing-bounded", "balancing-custom"]
      .into_iter()
      .map(|id| DispatcherConfig { id: id.into(), kind: DispatcherKind::Balancing })
      .collect(),
  );
  let mut system = system(settings, dispatchers);
  assert_delivery::<AnyQueue>(&mut system, |props| props.with_dispatcher("balancing"), &["first", "control", "last"]);
  assert_delivery::<AnyQueue>(&mut system, |props| props.with_dispatcher("balancing-bounded"), &["first", "control"]);
  assert_delivery::<AnyQueue>(&mut system, |props| props.with_dispatcher("balancing-custom"), &["first"]);
}

#[test]
fn pool_checks_routee_requirements_before_registering_the_router() {
  let mut settings = fixture();
  settings.set_dispatcher_mailbox_requirement("head", MailboxSemantics::Bounded.into());
  let mut system = system(settings, Dispatchers::default());
  let router = RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher("head");
  let rejected = recorder::<UnboundedControl>().0.with_dispatcher("unbounded").with_router(router.clone());
  assert!(matches!(system.actor_of_named(rejected, "pool"), Err(ActorCreationError::Configuration(_))));

  let (props, received) = recorder::<UnboundedControl>();
  let actor = system.actor_of_named(props.with_router(router), "pool").unwrap();
  actor.tell("first", actor.clone());
  actor.tell(Control, actor.clone());
  system.run_until_idle();
  assert_eq!(*received.lock().unwrap(), ["control", "first"]);
}

#[test]
fn pool_rejects_an_incompatible_head_mailbox() {
  let mut settings = fixture();
  settings
    .set_dispatcher_mailbox_requirement("head", MailboxSemantics::Bounded.into())
    .set_dispatcher_mailbox_kind("head", MailboxKind::Unbounded);
  let mut system = system(settings, Dispatchers::default());
  let props = recorder::<UnboundedControl>()
    .0
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher("head"));
  assert!(matches!(system.actor_of_named(props, "pool"), Err(ActorCreationError::Configuration(_))));
}

#[derive(Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct SelectionInput {
  name: String,
  mailbox: String,
  dispatcher: DispatcherInput,
  balancing: bool,
  overflow_attempts: usize,
  dispatcher_kind: String,
  default_dispatcher_kind: String,
  default_kind: String,
  mailbox_caps: ConfiguredCapacities,
  dispatcher_caps: ConfiguredCapacities,
  default_caps: ConfiguredCapacities,
  actor_need: Need,
  dispatcher_need: Need,
  default_dispatcher_need: Need,
  actor_binding: String,
  dispatcher_binding: String,
}

#[derive(Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
enum DispatcherInput {
  Omitted,
  Empty,
  Named,
}

#[derive(Debug, PartialEq, Eq, serde::Deserialize)]
struct ConfiguredCapacities {
  mailbox: usize,
  stash: usize,
}

impl ConfiguredCapacities {
  fn definition(&self) -> MailboxDefinition {
    MailboxDefinition::new(
      (self.mailbox > 0).then(|| CapacityLimit::from_count(self.mailbox)),
      (self.stash > 0).then(|| CapacityLimit::from_count(self.stash)),
    )
  }
}

#[derive(Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Need {
  #[serde(rename = "")]
  None,
  Bounded,
  Deque,
  Control,
  UnboundedControl,
  BoundedControl,
  Unknown,
}

impl Need {
  fn requirement(&self) -> Option<MailboxRequirement> {
    match self {
      | Self::None => AnyQueue::REQUIREMENT,
      | Self::Bounded => Bounded::REQUIREMENT,
      | Self::Deque => Deque::REQUIREMENT,
      | Self::Control => ControlAware::REQUIREMENT,
      | Self::UnboundedControl => UnboundedControl::REQUIREMENT,
      | Self::BoundedControl => BoundedControl::REQUIREMENT,
      | Self::Unknown => MissingBinding::REQUIREMENT,
    }
  }

  fn recorder(&self) -> (Props, Received) {
    match self {
      | Self::None => recorder::<AnyQueue>(),
      | Self::Bounded => recorder::<Bounded>(),
      | Self::Deque => recorder::<Deque>(),
      | Self::Control => recorder::<ControlAware>(),
      | Self::UnboundedControl => recorder::<UnboundedControl>(),
      | Self::BoundedControl => recorder::<BoundedControl>(),
      | Self::Unknown => recorder::<MissingBinding>(),
    }
  }
}

fn mailbox_id(kind: &str) -> &str {
  match kind {
    | "unbounded" | "missing" => kind,
    | "default" => DEFAULT,
    | "bounded" => BOUNDED,
    | "unbounded-deque" => UNBOUNDED_DEQUE,
    | "bounded-deque" => BOUNDED_DEQUE,
    | "control" => UNBOUNDED_CONTROL,
    | "bounded-control" => BOUNDED_CONTROL,
    | "logger" => "pekko.actor.mailbox.logger-queue",
    | _ => panic!("unknown mailbox in the Quint trace: {kind}"),
  }
}

fn mailbox_kind(kind: &str) -> Option<MailboxKind> {
  match kind {
    | "" => None,
    | "unbounded" => Some(MailboxKind::Unbounded),
    | "bounded" => Some(MailboxKind::Bounded),
    | "control" => Some(MailboxKind::UnboundedControlAware),
    | "bounded-control" => Some(MailboxKind::BoundedControlAware),
    | _ => panic!("unknown configured mailbox kind in the Quint trace: {kind}"),
  }
}

impl SelectionInput {
  fn settings(&self, dispatcher: &str) -> DispatchSettings {
    let mut settings = DispatchSettings::new();
    let default_def = self.default_caps.definition().with_push_timeout(PushTimeout::ZERO);
    settings.define_mailbox(DEFAULT, default_def);
    let mailbox_def = self.mailbox_caps.definition();
    if mailbox_def != MailboxDefinition::default() {
      settings.define_mailbox(mailbox_id(self.mailbox.as_str()), mailbox_def);
    }
    let definition = self.dispatcher_caps.definition();
    if definition != MailboxDefinition::default() {
      settings.define_dispatcher(dispatcher, definition);
    }
    if let Some(kind) = mailbox_kind(&self.default_kind) {
      settings.set_mailbox_kind(DEFAULT, kind);
    }
    // Every dispatcher falls back to the default one (`Dispatchers.scala:218-231`), so a
    // default that contradicts itself would also refuse the actors of the system.
    settings.set_dispatcher_mailbox_kind(INTERNAL_DISPATCHER_ID, MailboxKind::Unbounded);
    settings.set_dispatcher_mailbox_requirement(
      INTERNAL_DISPATCHER_ID,
      MailboxRequirement::Semantics(MailboxSemantics::Unbounded),
    );
    if let Some(kind) = mailbox_kind(&self.default_dispatcher_kind) {
      settings.set_dispatcher_mailbox_kind(DEFAULT_DISPATCHER_ID, kind);
    }
    if let Some(requirement) = self.default_dispatcher_need.requirement() {
      settings.set_dispatcher_mailbox_requirement(DEFAULT_DISPATCHER_ID, requirement);
    }
    if let Some(kind) = mailbox_kind(&self.dispatcher_kind) {
      settings.set_dispatcher_mailbox_kind(dispatcher, kind);
    }
    if let Some(requirement) = self.dispatcher_need.requirement() {
      settings.set_dispatcher_mailbox_requirement(dispatcher, requirement);
    }
    let bindings = [(&self.actor_need, &self.actor_binding), (&self.dispatcher_need, &self.dispatcher_binding)];
    for (need, binding) in bindings {
      if !binding.is_empty() {
        settings.bind_mailbox_requirement(need.requirement().expect("binding for a requirement"), mailbox_id(binding));
      }
    }
    settings
  }

  fn observe(&self) -> SelectionObservation {
    let (dispatcher, dispatchers) = if self.balancing {
      let id = "balancing";
      (id, Dispatchers::new(vec![DispatcherConfig { id: id.into(), kind: DispatcherKind::Balancing }]))
    } else if !self.default_dispatcher_kind.is_empty() || self.default_dispatcher_need != Need::None {
      let id = "plain";
      (id, Dispatchers::new(vec![DispatcherConfig { id: id.into(), kind: DispatcherKind::Default }]))
    } else {
      (DEFAULT_DISPATCHER_ID, Dispatchers::default())
    };
    let mut system = system(self.settings(dispatcher), dispatchers);
    let (mut props, received) = self.actor_need.recorder();
    props = match self.dispatcher {
      | DispatcherInput::Omitted => props,
      | DispatcherInput::Empty => props.with_dispatcher(""),
      | DispatcherInput::Named => props.with_dispatcher(dispatcher),
    };
    if !self.mailbox.is_empty() {
      props = props.with_mailbox(mailbox_id(&self.mailbox));
    }
    match system.actor_of_named(props, "candidate") {
      | Ok(actor) => SelectionObservation::new(
        &deliver(&mut system, &actor, &received),
        first_dead_letter(&mut system, &actor, self.overflow_attempts),
        first_stash_overflow(&mut system, &actor, self.overflow_attempts),
      ),
      | Err(ActorCreationError::Configuration(_)) => SelectionObservation::new(&["rejected"], 0, 0),
      | Err(error) => panic!("{}: {error}", self.name),
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct SelectionObservation {
  delivered: Vec<String>,
  first_dead_letter: usize,
  first_stash_overflow: usize,
}

impl SelectionObservation {
  fn new(delivered: &[&str], first_dead_letter: usize, first_stash_overflow: usize) -> Self {
    Self {
      delivered: delivered.iter().map(|message| (*message).to_owned()).collect(),
      first_dead_letter,
      first_stash_overflow,
    }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct SelectionMismatch {
  index: usize,
  case: String,
  quint: SelectionObservation,
  rust: SelectionObservation,
}

#[derive(Default, Debug)]
struct ReplayLog {
  steps_replayed: usize,
  mismatches: Vec<SelectionMismatch>,
}

#[derive(Debug, serde::Deserialize)]
struct SelectionState {
  cursor: usize,
  input: SelectionInput,
  observed: SelectionObservation,
  #[serde(skip)]
  log: Option<Arc<Mutex<ReplayLog>>>,
}

impl PartialEq for SelectionState {
  fn eq(&self, other: &Self) -> bool {
    let (model, log) = match (&self.log, &other.log) {
      | (None, Some(log)) => (self, log),
      | (Some(log), None) => (other, log),
      | _ => return false,
    };
    if model.cursor == 0 {
      return true;
    }
    let mut log = log.lock().unwrap();
    log.steps_replayed += 1;
    let actual = model.input.observe();
    if actual != model.observed {
      log.mismatches.push(SelectionMismatch {
        index: model.cursor - 1,
        case: model.input.name.clone(),
        quint: model.observed.clone(),
        rust: actual,
      });
    }
    true
  }
}

impl Eq for SelectionState {}

struct MailboxSelectionDriver {
  log: Arc<Mutex<ReplayLog>>,
}

impl ReplayDriver for MailboxSelectionDriver {
  type State = SelectionState;

  fn config() -> ReplayConfig {
    ReplayConfig::default()
  }

  fn step(&mut self, _step: &dyn StepView) -> QuintResult {
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    QuintState::from_driver(self)
  }
}

impl Driver for MailboxSelectionDriver {
  type State = SelectionState;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &QuintStep) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl QuintState<MailboxSelectionDriver> for SelectionState {
  fn from_driver(driver: &MailboxSelectionDriver) -> QuintResult<Self> {
    Ok(Self {
      cursor: 0,
      input: SelectionInput {
        name: String::new(),
        mailbox: String::new(),
        dispatcher: DispatcherInput::Omitted,
        balancing: false,
        overflow_attempts: 0,
        dispatcher_kind: String::new(),
        default_dispatcher_kind: String::new(),
        default_kind: String::new(),
        mailbox_caps: ConfiguredCapacities { mailbox: 0, stash: 0 },
        dispatcher_caps: ConfiguredCapacities { mailbox: 0, stash: 0 },
        default_caps: ConfiguredCapacities { mailbox: 0, stash: 0 },
        actor_need: Need::None,
        dispatcher_need: Need::None,
        default_dispatcher_need: Need::None,
        actor_binding: String::new(),
        dispatcher_binding: String::new(),
      },
      observed: SelectionObservation::new(&[], 0, 0),
      log: Some(Arc::clone(&driver.log)),
    })
  }
}

fn replay_selection_action(step_action: &str) -> ReplayLog {
  let log = Arc::new(Mutex::new(ReplayLog::default()));
  let driver = MailboxSelectionDriver { log: Arc::clone(&log) };
  let config = Config {
    test_name: format!("mailbox_selection by {step_action}"),
    gen_config: RunConfig {
      spec: String::from(MAILBOX_SELECTION_SPEC),
      main: Some(String::from("mailbox_selection")),
      init: Some(String::from("init")),
      step: Some(String::from(step_action)),
      max_samples: Some(1),
      max_steps: Some(MAILBOX_SELECTION_CASES),
      seed: String::from(MAILBOX_SELECTION_SEED),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
  .unwrap_or_else(|error| panic!("{step_action} replay failed: {error:#}"));
  Arc::try_unwrap(log).expect("replay finished").into_inner().unwrap()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_selection_matches_quint() {
  let log = replay_selection_action("step");
  assert_eq!(log.steps_replayed, MAILBOX_SELECTION_CASES, "one observation per creation");
  assert!(log.mismatches.is_empty(), "mailbox selection mismatches (Quint vs Rust): {:#?}", log.mismatches);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_selection_rejects_quint_counterexamples() {
  let rejected: &[&str] = &["rejected"];
  let fifo: &[&str] = &["first", "control", "last"];
  let priority: &[&str] = &["control", "first", "last"];
  let bounded_fifo: &[&str] = &["first", "control"];
  let bounded_priority: &[&str] = &["control", "first"];
  let mutants = [
    ("withoutFallback", 6, "fallback-incompatible", (bounded_fifo, 3, 0), (rejected, 0, 0)),
    ("withoutDefaultDispatcherRequirement", 8, "default-dispatcher-requirement", (bounded_fifo, 3, 0), (fifo, 0, 0)),
    ("withoutDispatcherCheck", 11, "dispatcher-mismatch", (rejected, 0, 0), (fifo, 0, 0)),
    ("withoutBalancingControl", 13, "balancing-control", (priority, 0, 0), (rejected, 0, 0)),
    ("withoutDefaultKind", 17, "omitted-dispatcher-configured-default", (priority, 0, 0), (fifo, 0, 0)),
    (
      "withoutEmptyDispatcherStash",
      18,
      "empty-dispatcher-capacity",
      (bounded_priority, 3, 4),
      (bounded_priority, 3, 0),
    ),
    ("withoutDefaultStash", 21, "stash-falls-back-to-default", (fifo, 0, 3), (fifo, 0, 0)),
    ("withDefaultMailboxStashFirst", 22, "stash-explicit-default-uses-dispatcher", (fifo, 0, 4), (fifo, 0, 2)),
    ("withoutBuiltinLookup", 1, "explicit-mailbox", (priority, 0, 0), (rejected, 0, 0)),
    ("withoutBuiltinInheritance", 3, "builtin-bounded-deque-inherits-default", (fifo, 5, 0), (fifo, 1001, 0)),
    (
      "withoutNamedDispatcherFallback",
      26,
      "named-dispatcher-inherits-default-requirement",
      (bounded_fifo, 3, 0),
      (fifo, 0, 0),
    ),
  ];
  for (action, index, case, (ordered, dead, overflow), (wrong_order, wrong_dead, wrong_overflow)) in mutants {
    let log = replay_selection_action(action);
    assert_eq!(log.steps_replayed, MAILBOX_SELECTION_CASES, "{action}: full trace must replay");
    let first = log.mismatches.first().unwrap_or_else(|| panic!("{action}: expected divergence at {case}"));
    assert_eq!(first.index, index, "{action}: first divergent creation index");
    assert_eq!(first.case, case, "{action}: first divergent creation case");
    assert_eq!(first.rust, SelectionObservation::new(ordered, dead, overflow), "{action}: real Rust observation");
    assert_eq!(
      first.quint,
      SelectionObservation::new(wrong_order, wrong_dead, wrong_overflow),
      "{action}: broken Quint mutant observation"
    );
  }
}

// The cases of `ActorMailboxSpec` (Pekko v2.0.0), one test per case, in
// the original's order. Each test is named after the original's title
// ("An Actor must <title>"), in snake case.
//
// Differences from the original:
// - `mailboxConf` is HOCON. The port builds the same dispatchers,
//   mailboxes, requirement bindings and deployments as typed values in
//   `spec_system`, under the original's names.
// - The original reads the queue's class through the internal
//   `ActorCell.mailbox.messageQueue` and checks it against marker
//   traits. The port has no such reading, and adds none for the test.
//   It observes each marker through behaviour (`QueueType`):
//   - bounded: a queue of `SPEC_CAPACITY` drops the last of three
//     messages. The original's capacity is 1000; a capacity of 2 makes
//     the drop observable with three messages.
//   - unbounded: no message is dropped.
//   - control-aware: a control message sent second is received first.
//   - deque: a deque queue behaves like the plain queue of the same
//     bound in the port, so this marker is observed as the creation's
//     answer to queue requirements (see `shows`).
//   `queue_types_are_told_apart` checks that every observation can fail.
// - `Stash` implies a deque requirement in the original. A port actor
//   declares it with `Actor::mailbox_requirement` (`Recorder<Deque>`).
// - `Props[T]`, `Props(new T)` and `Props(classOf[T], args)` all become
//   `Props::new` with a factory closure.
// - The port has no push time-out: a bounded queue sends its overflow to
//   the dead letters at once, which is the zero time-out of the original
//   (a positive time-out is #256).

const SPEC_CAPACITY: usize = 2;
const MC_BOUNDED: &str = "MCBoundedMessageQueueSemantics";

#[derive(Clone, Copy, Debug)]
enum QueueType {
  Unbounded,
  Bounded,
  Deque,
  ControlAware,
}

const UNBOUNDED_MAILBOX_TYPES: &[QueueType] = &[QueueType::Unbounded];
const BOUNDED_MAILBOX_TYPES: &[QueueType] = &[QueueType::Bounded];
const UNBOUNDED_DEQ_MAILBOX_TYPES: &[QueueType] = &[QueueType::Deque, QueueType::Unbounded];
const BOUNDED_DEQ_MAILBOX_TYPES: &[QueueType] = &[QueueType::Deque, QueueType::Bounded];
const BOUNDED_CONTROL_AWARE_MAILBOX_TYPES: &[QueueType] = &[QueueType::Bounded, QueueType::ControlAware];
const UNBOUNDED_CONTROL_AWARE_MAILBOX_TYPES: &[QueueType] = &[QueueType::Unbounded, QueueType::ControlAware];

struct McBoundedMailbox;
impl MessageQueueFactory for McBoundedMailbox {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(BoundedQueue::new(SPEC_CAPACITY, locks))
  }
}

fn mc_bounded() -> MailboxSemantics {
  MailboxSemantics::Custom(Cow::Borrowed(MC_BOUNDED))
}

fn spec_settings() -> DispatchSettings {
  let mut settings = DispatchSettings::new();
  settings
    .define_mailbox(DEFAULT, MailboxDefinition::bounded(SPEC_CAPACITY, 0).with_push_timeout(PushTimeout::ZERO))
    .set_mailbox_kind(DEFAULT, MailboxKind::Unbounded);
  for (dispatcher, kind) in [
    ("unbounded-dispatcher", MailboxKind::Unbounded),
    ("bounded-dispatcher", MailboxKind::Bounded),
    ("requiring-bounded-dispatcher", MailboxKind::Bounded),
    ("balancing-bounded-dispatcher", MailboxKind::Bounded),
  ] {
    settings.set_dispatcher_mailbox_kind(dispatcher, kind);
  }
  settings
    .set_dispatcher_mailbox_requirement("requiring-bounded-dispatcher", MailboxSemantics::Bounded.into())
    .set_dispatcher_mailbox_requirement("requiring-balancing-bounded-dispatcher", mc_bounded().into());
  for (mailbox, kind) in [
    ("unbounded-mailbox", MailboxKind::Unbounded),
    ("bounded-mailbox", MailboxKind::Bounded),
    ("bounded-mailbox-with-zero-pushtimeout", MailboxKind::Bounded),
    ("bounded-control-aware-mailbox", MailboxKind::BoundedControlAware),
    ("unbounded-control-aware-mailbox", MailboxKind::UnboundedControlAware),
    ("mc-bounded-mailbox", MailboxKind::Custom(Arc::new(McBoundedMailbox), mc_bounded())),
  ] {
    settings.define_mailbox(mailbox, MailboxDefinition::bounded(SPEC_CAPACITY, 0)).set_mailbox_kind(mailbox, kind);
  }
  settings
    .bind_mailbox_requirement(mc_bounded().into(), "mc-bounded-mailbox")
    .declare_custom_mailbox_requirements(MC_BOUNDED, vec![MailboxRequirement::MultipleConsumer]);
  settings
}

fn spec_dispatchers() -> Dispatchers {
  Dispatchers::new(
    ["balancing-dispatcher", "balancing-bounded-dispatcher", "requiring-balancing-bounded-dispatcher"]
      .into_iter()
      .map(|id| DispatcherConfig { id: id.into(), kind: DispatcherKind::Balancing })
      .collect(),
  )
}

fn spec_deployer() -> Deployer {
  let deployments = [
    ("/default-default", "", ""),
    ("/default-override-from-props", "", ""),
    ("/default-override-from-trait", "", ""),
    ("/default-override-from-trait-bounded-control-aware", "", ""),
    ("/default-override-from-trait-unbounded-control-aware", "", ""),
    ("/default-override-from-stash", "", ""),
    ("/default-bounded", "", "bounded-mailbox"),
    ("/default-bounded-control-aware", "", "bounded-control-aware-mailbox"),
    ("/default-unbounded-control-aware", "", "unbounded-control-aware-mailbox"),
    ("/default-bounded-mailbox-with-zero-pushtimeout", "", "bounded-mailbox-with-zero-pushtimeout"),
    ("/default-unbounded-deque", "", UNBOUNDED_DEQUE),
    ("/default-unbounded-deque-override-trait", "", UNBOUNDED_DEQUE),
    ("/unbounded-default", "unbounded-dispatcher", ""),
    ("/unbounded-default-override-trait", "unbounded-dispatcher", ""),
    ("/unbounded-bounded", "unbounded-dispatcher", "bounded-mailbox"),
    ("/bounded-default", "bounded-dispatcher", ""),
    ("/bounded-unbounded", "bounded-dispatcher", "unbounded-mailbox"),
    ("/bounded-unbounded-override-props", "bounded-dispatcher", "unbounded-mailbox"),
    ("/bounded-deque-requirements-configured", "requiring-bounded-dispatcher", BOUNDED_DEQUE),
    ("/bounded-deque-require-unbounded-configured", "requiring-bounded-dispatcher", UNBOUNDED_DEQUE),
    ("/bounded-deque-require-unbounded-unconfigured", "requiring-bounded-dispatcher", ""),
    ("/bounded-deque-requirements-configured-props-disp", "", BOUNDED_DEQUE),
    ("/bounded-deque-require-unbounded-configured-props-disp", "", UNBOUNDED_DEQUE),
    ("/bounded-deque-requirements-configured-props-mail", "requiring-bounded-dispatcher", ""),
    ("/bounded-deque-require-unbounded-configured-props-mail", "requiring-bounded-dispatcher", ""),
    ("/bounded-deque-require-unbounded-unconfigured-props-mail", "requiring-bounded-dispatcher", ""),
  ];
  Deployer::from_sections(deployments.into_iter().map(|(path, dispatcher, mailbox)| {
    let section = DeploymentSection {
      dispatcher: String::from(dispatcher).into(),
      mailbox: String::from(mailbox).into(),
      ..DeploymentSection::empty()
    };
    (path.to_string(), section)
  }))
  .expect("the deployments of the spec are valid")
}

fn spec_system() -> ActorSystem {
  let setup =
    ActorSystemSetup::empty().with_setup(spec_settings()).with_setup(spec_dispatchers()).with_setup(spec_deployer());
  let system = ActorSystem::with_setup("ActorMailboxSpec", Arc::new(ChannelBoundary::new()), setup);
  system.register_control_message::<Control>();
  system
}

type Configure<'a> = &'a dyn Fn(Props) -> Props;

fn as_given(props: Props) -> Props {
  props
}

fn reporting<N: QueueNeed + 'static>(received: Received) -> Props {
  Props::new(move || Recorder::<N> { received: Arc::clone(&received), flushing: false, need: PhantomData })
}

/// One of the original's reporting actor classes: how to build it, and
/// whether it requires a deque as `Stash` does.
#[derive(Clone, Copy)]
struct Reporter {
  props: fn(Received) -> Props,
  requires_deque: bool,
}

const QUEUE_REPORTING_ACTOR: Reporter = Reporter { props: reporting::<AnyQueue>, requires_deque: false };
const BOUNDED_QUEUE_REPORTING_ACTOR: Reporter = Reporter { props: reporting::<Bounded>, requires_deque: false };
const BOUNDED_CONTROL_AWARE_QUEUE_REPORTING_ACTOR: Reporter =
  Reporter { props: reporting::<BoundedControl>, requires_deque: false };
const UNBOUNDED_CONTROL_AWARE_QUEUE_REPORTING_ACTOR: Reporter =
  Reporter { props: reporting::<UnboundedControl>, requires_deque: false };
const STASH_QUEUE_REPORTING_ACTOR: Reporter = Reporter { props: reporting::<Deque>, requires_deque: true };
const STASH_QUEUE_REPORTING_ACTOR_WITH_PARAMS: Reporter = Reporter {
  props: |received| Props::new(move || stash_reporting_with_params(17, "hello", Arc::clone(&received))),
  requires_deque: true,
};

fn stash_reporting_with_params(_i: i32, _s: &str, received: Received) -> Recorder<Deque> {
  Recorder { received, flushing: false, need: PhantomData }
}

fn creates(props: Props, configure: Configure<'_>, name: &str) -> bool {
  spec_system().actor_of_named(configure(props), name).is_ok()
}

/// Whether `actor`, configured by `configure` and created under `name`,
/// shows the behaviour of `queue_type`.
///
/// An actor that requires a deque is created only on a deque queue. For
/// any other actor, a deque-requiring actor with the same props and name
/// must be accepted, and a control-aware-requiring one refused: the
/// refusal shows that the configuration fixes the queue, so the first
/// acceptance is not the deque requirement choosing a queue of its own.
fn shows(actor: Reporter, configure: Configure<'_>, name: &str, queue_type: QueueType) -> bool {
  match queue_type {
    | QueueType::Deque if actor.requires_deque => creates((actor.props)(Received::default()), configure, name),
    | QueueType::Deque => {
      creates(reporting::<Deque>(Received::default()), configure, name)
        && !creates(reporting::<ControlAware>(Received::default()), configure, name)
    },
    | QueueType::Unbounded => delivered_to(actor, configure, name).len() == 3,
    | QueueType::Bounded => delivered_to(actor, configure, name).len() == SPEC_CAPACITY,
    | QueueType::ControlAware => delivered_to(actor, configure, name).first() == Some(&"control"),
  }
}

/// The messages `actor`, configured by `configure` and created under
/// `name`, receives from [`deliver`], in the order it receives them.
fn delivered_to(actor: Reporter, configure: Configure<'_>, name: &str) -> Vec<&'static str> {
  let mut system = spec_system();
  let received = Received::default();
  let reporter =
    system.actor_of_named(configure((actor.props)(Arc::clone(&received))), name).expect("the actor is created");
  deliver(&mut system, &reporter, &received)
}

/// `checkMailboxQueue` of the original.
fn check_mailbox_queue(actor: Reporter, configure: Configure<'_>, name: &str, types: &[QueueType]) {
  for &queue_type in types {
    assert!(shows(actor, configure, name, queue_type), "the queue of [{name}] is not {queue_type:?}");
  }
}

fn expect_configuration_error(actor: Reporter, configure: Configure<'_>, name: &str) {
  let result = spec_system().actor_of_named(configure((actor.props)(Received::default())), name);
  assert!(matches!(result, Err(ActorCreationError::Configuration(_))), "[{name}] was not refused: {:?}", result.err());
}

#[test]
fn queue_types_are_told_apart() {
  let types = [QueueType::Unbounded, QueueType::Bounded, QueueType::Deque, QueueType::ControlAware];
  let shown = [
    (None, [true, false, false, false]),
    (Some("unbounded-mailbox"), [true, false, false, false]),
    (Some("bounded-mailbox"), [false, true, false, false]),
    (Some(UNBOUNDED_DEQUE), [true, false, true, false]),
    (Some(BOUNDED_DEQUE), [false, true, true, false]),
    (Some("unbounded-control-aware-mailbox"), [true, false, false, true]),
    (Some("bounded-control-aware-mailbox"), [false, true, false, true]),
  ];
  for (mailbox, expected) in shown {
    let configure = |props: Props| match mailbox {
      | Some(mailbox) => props.with_mailbox(mailbox),
      | None => props,
    };
    for (queue_type, expected) in types.into_iter().zip(expected) {
      let observed = shows(QUEUE_REPORTING_ACTOR, &configure, "probe", queue_type);
      assert_eq!(observed, expected, "{queue_type:?} of [{mailbox:?}]");
    }
  }
}

#[test]
fn get_an_unbounded_message_queue_by_default() {
  check_mailbox_queue(QUEUE_REPORTING_ACTOR, &as_given, "default-default", UNBOUNDED_MAILBOX_TYPES);
}

#[test]
fn get_an_unbounded_deque_message_queue_when_it_is_only_configured_on_the_props() {
  check_mailbox_queue(
    QUEUE_REPORTING_ACTOR,
    &|props| props.with_mailbox(UNBOUNDED_DEQUE),
    "default-override-from-props",
    UNBOUNDED_DEQ_MAILBOX_TYPES,
  );
}

#[test]
fn get_a_bounded_message_queue_when_its_only_configured_with_requires_mailbox() {
  check_mailbox_queue(BOUNDED_QUEUE_REPORTING_ACTOR, &as_given, "default-override-from-trait", BOUNDED_MAILBOX_TYPES);
}

#[test]
fn get_an_unbounded_deque_message_queue_when_its_only_mixed_with_stash() {
  let types = UNBOUNDED_DEQ_MAILBOX_TYPES;
  check_mailbox_queue(STASH_QUEUE_REPORTING_ACTOR, &as_given, "default-override-from-stash", types);
  check_mailbox_queue(STASH_QUEUE_REPORTING_ACTOR, &as_given, "default-override-from-stash2", types);
  check_mailbox_queue(STASH_QUEUE_REPORTING_ACTOR_WITH_PARAMS, &as_given, "default-override-from-stash3", types);
  check_mailbox_queue(STASH_QUEUE_REPORTING_ACTOR_WITH_PARAMS, &as_given, "default-override-from-stash4", types);
}

#[test]
fn get_a_bounded_message_queue_when_its_configured_as_mailbox() {
  check_mailbox_queue(QUEUE_REPORTING_ACTOR, &as_given, "default-bounded", BOUNDED_MAILBOX_TYPES);
}

#[test]
fn get_an_unbounded_deque_message_queue_when_its_configured_as_mailbox() {
  check_mailbox_queue(QUEUE_REPORTING_ACTOR, &as_given, "default-unbounded-deque", UNBOUNDED_DEQ_MAILBOX_TYPES);
}

#[test]
fn get_a_bounded_control_aware_message_queue_when_its_configured_as_mailbox() {
  check_mailbox_queue(
    QUEUE_REPORTING_ACTOR,
    &as_given,
    "default-bounded-control-aware",
    BOUNDED_CONTROL_AWARE_MAILBOX_TYPES,
  );
}

#[test]
fn get_an_unbounded_control_aware_message_queue_when_its_configured_as_mailbox() {
  check_mailbox_queue(
    QUEUE_REPORTING_ACTOR,
    &as_given,
    "default-unbounded-control-aware",
    UNBOUNDED_CONTROL_AWARE_MAILBOX_TYPES,
  );
}

#[test]
fn get_a_bounded_control_aware_message_queue_when_its_only_configured_with_requires_mailbox() {
  check_mailbox_queue(
    BOUNDED_CONTROL_AWARE_QUEUE_REPORTING_ACTOR,
    &as_given,
    "default-override-from-trait-bounded-control-aware",
    BOUNDED_CONTROL_AWARE_MAILBOX_TYPES,
  );
}

#[test]
fn get_an_unbounded_control_aware_message_queue_when_its_only_configured_with_requires_mailbox() {
  check_mailbox_queue(
    UNBOUNDED_CONTROL_AWARE_QUEUE_REPORTING_ACTOR,
    &as_given,
    "default-override-from-trait-unbounded-control-aware",
    UNBOUNDED_CONTROL_AWARE_MAILBOX_TYPES,
  );
}

#[test]
fn fail_to_create_actor_when_an_unbounded_dequeu_message_queue_is_configured_as_mailbox_overriding_request_mailbox() {
  expect_configuration_error(BOUNDED_QUEUE_REPORTING_ACTOR, &as_given, "default-unbounded-deque-override-trait");
}

#[test]
fn get_an_unbounded_message_queue_when_defined_in_dispatcher() {
  check_mailbox_queue(QUEUE_REPORTING_ACTOR, &as_given, "unbounded-default", UNBOUNDED_MAILBOX_TYPES);
}

#[test]
fn fail_to_create_actor_when_an_unbounded_message_queue_is_defined_in_dispatcher_overriding_request_mailbox() {
  expect_configuration_error(BOUNDED_QUEUE_REPORTING_ACTOR, &as_given, "unbounded-default-override-trait");
}

#[test]
fn get_a_bounded_message_queue_when_its_configured_as_mailbox_overriding_unbounded_in_dispatcher() {
  check_mailbox_queue(QUEUE_REPORTING_ACTOR, &as_given, "unbounded-bounded", BOUNDED_MAILBOX_TYPES);
}

#[test]
fn get_a_bounded_message_queue_when_defined_in_dispatcher() {
  check_mailbox_queue(QUEUE_REPORTING_ACTOR, &as_given, "bounded-default", BOUNDED_MAILBOX_TYPES);
}

#[test]
fn get_a_bounded_message_queue_with_0_push_timeout_when_defined_in_dispatcher() {
  let name = "default-bounded-mailbox-with-zero-pushtimeout";
  check_mailbox_queue(QUEUE_REPORTING_ACTOR, &as_given, name, BOUNDED_MAILBOX_TYPES);
  let mut system = spec_system();
  let actor = system.actor_of_named((QUEUE_REPORTING_ACTOR.props)(Received::default()), name).unwrap();
  assert_eq!(first_dead_letter(&mut system, &actor, SPEC_CAPACITY + 2), SPEC_CAPACITY + 1);
}

#[test]
fn get_an_unbounded_message_queue_when_its_configured_as_mailbox_overriding_bounded_in_dispatcher() {
  check_mailbox_queue(QUEUE_REPORTING_ACTOR, &as_given, "bounded-unbounded", UNBOUNDED_MAILBOX_TYPES);
}

#[test]
fn get_an_unbounded_message_queue_overriding_configuration_on_the_props() {
  let configure = |props: Props| props.with_mailbox(UNBOUNDED_DEQUE);
  let name = "bounded-unbounded-override-props";
  check_mailbox_queue(QUEUE_REPORTING_ACTOR, &configure, name, UNBOUNDED_MAILBOX_TYPES);
  // The deque of the props is unbounded too; only its absence shows that the deployment overrode it.
  assert!(!shows(QUEUE_REPORTING_ACTOR, &configure, name, QueueType::Deque));
}

#[test]
fn get_a_bounded_deque_based_message_queue_if_configured_and_required() {
  check_mailbox_queue(
    STASH_QUEUE_REPORTING_ACTOR,
    &as_given,
    "bounded-deque-requirements-configured",
    BOUNDED_DEQ_MAILBOX_TYPES,
  );
}

#[test]
fn fail_with_a_unbounded_deque_based_message_queue_if_configured_and_required() {
  expect_configuration_error(STASH_QUEUE_REPORTING_ACTOR, &as_given, "bounded-deque-require-unbounded-configured");
}

#[test]
fn fail_with_a_bounded_deque_based_message_queue_if_not_configured() {
  expect_configuration_error(STASH_QUEUE_REPORTING_ACTOR, &as_given, "bounded-deque-require-unbounded-unconfigured");
}

#[test]
fn get_a_bounded_deque_based_message_queue_if_configured_and_required_with_props() {
  check_mailbox_queue(
    STASH_QUEUE_REPORTING_ACTOR,
    &|props| props.with_dispatcher("requiring-bounded-dispatcher").with_mailbox(BOUNDED_DEQUE),
    "bounded-deque-requirements-configured-props",
    BOUNDED_DEQ_MAILBOX_TYPES,
  );
}

#[test]
fn fail_with_a_unbounded_deque_based_message_queue_if_configured_and_required_with_props() {
  expect_configuration_error(
    STASH_QUEUE_REPORTING_ACTOR,
    &|props| props.with_dispatcher("requiring-bounded-dispatcher").with_mailbox(UNBOUNDED_DEQUE),
    "bounded-deque-require-unbounded-configured-props",
  );
}

#[test]
fn fail_with_a_bounded_deque_based_message_queue_if_not_configured_with_props() {
  expect_configuration_error(
    STASH_QUEUE_REPORTING_ACTOR,
    &|props| props.with_dispatcher("requiring-bounded-dispatcher"),
    "bounded-deque-require-unbounded-unconfigured-props",
  );
}

#[test]
fn get_a_bounded_deque_based_message_queue_if_configured_and_required_with_props_dispatcher() {
  check_mailbox_queue(
    STASH_QUEUE_REPORTING_ACTOR,
    &|props| props.with_dispatcher("requiring-bounded-dispatcher"),
    "bounded-deque-requirements-configured-props-disp",
    BOUNDED_DEQ_MAILBOX_TYPES,
  );
}

#[test]
fn fail_with_a_unbounded_deque_based_message_queue_if_configured_and_required_with_props_dispatcher() {
  expect_configuration_error(
    STASH_QUEUE_REPORTING_ACTOR,
    &|props| props.with_dispatcher("requiring-bounded-dispatcher"),
    "bounded-deque-require-unbounded-configured-props-disp",
  );
}

#[test]
fn fail_with_a_bounded_deque_based_message_queue_if_not_configured_with_props_dispatcher() {
  expect_configuration_error(
    STASH_QUEUE_REPORTING_ACTOR,
    &|props| props.with_dispatcher("requiring-bounded-dispatcher"),
    "bounded-deque-require-unbounded-unconfigured-props-disp",
  );
}

#[test]
fn get_a_bounded_deque_based_message_queue_if_configured_and_required_with_props_mailbox() {
  check_mailbox_queue(
    STASH_QUEUE_REPORTING_ACTOR,
    &|props| props.with_mailbox(BOUNDED_DEQUE),
    "bounded-deque-requirements-configured-props-mail",
    BOUNDED_DEQ_MAILBOX_TYPES,
  );
}

#[test]
fn fail_with_a_unbounded_deque_based_message_queue_if_configured_and_required_with_props_mailbox() {
  expect_configuration_error(
    STASH_QUEUE_REPORTING_ACTOR,
    &|props| props.with_mailbox(UNBOUNDED_DEQUE),
    "bounded-deque-require-unbounded-configured-props-mail",
  );
}

#[test]
fn fail_with_a_bounded_deque_based_message_queue_if_not_configured_with_props_mailbox() {
  expect_configuration_error(
    STASH_QUEUE_REPORTING_ACTOR,
    &as_given,
    "bounded-deque-require-unbounded-unconfigured-props-mail",
  );
}

#[test]
fn get_an_unbounded_message_queue_with_a_balancing_dispatcher() {
  check_mailbox_queue(
    QUEUE_REPORTING_ACTOR,
    &|props| props.with_dispatcher("balancing-dispatcher"),
    "unbounded-balancing",
    UNBOUNDED_MAILBOX_TYPES,
  );
}

#[test]
fn get_a_bounded_message_queue_with_a_balancing_bounded_dispatcher() {
  check_mailbox_queue(
    QUEUE_REPORTING_ACTOR,
    &|props| props.with_dispatcher("balancing-bounded-dispatcher"),
    "bounded-balancing",
    BOUNDED_MAILBOX_TYPES,
  );
}

#[test]
fn get_a_bounded_message_queue_with_a_requiring_balancing_bounded_dispatcher() {
  check_mailbox_queue(
    QUEUE_REPORTING_ACTOR,
    &|props| props.with_dispatcher("requiring-balancing-bounded-dispatcher"),
    "requiring-bounded-balancing",
    BOUNDED_MAILBOX_TYPES,
  );
}
