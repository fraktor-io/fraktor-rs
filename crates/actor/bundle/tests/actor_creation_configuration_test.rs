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

use core::error::Error;
use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::DebugSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::deploy::{
  CustomRouterRegistry, Deployer, DeploymentSection, GroupKind, RouterSelection,
};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{
  DispatchSettings, MailboxDefinition, MailboxKind, MailboxRequirement, MailboxSemantics, PushTimeout,
};
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::error::ActorSpawnError;
use fraktor_actor_kernel::kernel::actor::error::ConfigurationError;
use fraktor_actor_kernel::kernel::actor::error::InvalidActorNameError;
use fraktor_actor_kernel::kernel::actor::logging::{Debug, Error as ErrorEvent, LogEvent};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, GuardianSupervisorStrategy, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::UnhandledMessage;
use fraktor_actor_kernel::kernel::dispatch::{
  message_queue::{BoundedQueue, MessagePriority, MessageQueue, MessageQueueFactory, PriorityQueue, UnboundedQueue},
  DispatcherConfig, DispatcherKind, Dispatchers, DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::management::AdjustPoolSize;
use fraktor_actor_kernel::kernel::routing::router_config::{
  CustomRouterConfig, FromConfig, GroupRouterConfig, PoolKind, RouterConfig,
};
use fraktor_actor_kernel::kernel::routing::{RoundRobinRoutingLogic, Router};
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::panic;
use std::sync;
use std::thread;
const UNKNOWN_DISPATCHER: &str = "missing-dispatcher";
const UNKNOWN_MAILBOX: &str = "missing-mailbox";

fn system() -> ActorSystem {
  ActorSystem::new("ActorCreationConfiguration", Arc::new(ChannelBoundary::new()))
}

struct CountStarts(Arc<AtomicUsize>);

impl Actor for CountStarts {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

fn counting_props(starts: &Arc<AtomicUsize>) -> Props {
  let starts = Arc::clone(starts);
  Props::new(move || CountStarts(Arc::clone(&starts)))
}

fn invalid_recipes(both: bool) -> Vec<(&'static str, Props, Arc<AtomicUsize>)> {
  let dispatcher_starts = Arc::new(AtomicUsize::new(0));
  let mailbox_starts = Arc::new(AtomicUsize::new(0));
  let mut recipes = vec![
    (UNKNOWN_DISPATCHER, counting_props(&dispatcher_starts).with_dispatcher(UNKNOWN_DISPATCHER), dispatcher_starts),
    (UNKNOWN_MAILBOX, counting_props(&mailbox_starts).with_mailbox(UNKNOWN_MAILBOX), mailbox_starts),
  ];
  if both {
    let starts = Arc::new(AtomicUsize::new(0));
    let props = counting_props(&starts).with_dispatcher(UNKNOWN_DISPATCHER).with_mailbox(UNKNOWN_MAILBOX);
    recipes.push((UNKNOWN_DISPATCHER, props, starts));
  }
  recipes
}

fn assert_configuration(result: Result<ActorRef, ActorCreationError>, id: &str) {
  match result {
    | Err(error) => {
      assert!(error.is::<ConfigurationError>(), "expected ConfigurationError, got {error:?}");
      assert!(!error.is::<InvalidActorNameError>(), "Configuration must not match InvalidActorNameError");
      assert!(!error.is::<ActorSpawnError>(), "Configuration must not match ActorSpawnError");
      match error {
        | ActorCreationError::Configuration(inner) => assert!(inner.to_string().contains(id), "{inner}"),
        | other => panic!("expected a configuration error for {id}, got {other:?}"),
      }
    },
    | other => panic!("expected a configuration error for {id}, got {other:?}"),
  }
}

fn assert_invalid_name(result: Result<ActorRef, ActorCreationError>, expected: InvalidActorNameError) {
  match result {
    | Err(error) => {
      assert!(error.is::<InvalidActorNameError>(), "expected InvalidActorNameError, got {error:?}");
      assert!(!error.is::<ActorSpawnError>(), "InvalidName must not match ActorSpawnError");
      assert!(!error.is::<ConfigurationError>(), "InvalidName must not match ConfigurationError");
      match error {
        | ActorCreationError::InvalidName(inner) => assert_eq!(inner, expected),
        | other => panic!("expected {expected}, got {other:?}"),
      }
    },
    | other => panic!("expected {expected}, got {other:?}"),
  }
}

fn assert_spawn_refused(result: Result<ActorRef, ActorCreationError>, expected: ActorSpawnError) {
  match result {
    | Err(error) => {
      assert!(error.is::<ActorSpawnError>(), "expected ActorSpawnError, got {error:?}");
      assert!(!error.is::<InvalidActorNameError>(), "Spawn must not match InvalidActorNameError");
      assert!(!error.is::<ConfigurationError>(), "Spawn must not match ConfigurationError");
      match error {
        | ActorCreationError::Spawn(inner) => assert_eq!(inner, expected),
        | other => panic!("expected {expected}, got {other:?}"),
      }
    },
    | other => panic!("expected {expected}, got {other:?}"),
  }
}

fn assert_panic(result: thread::Result<ActorRef>, diagnostic: &str) {
  let panic = result.expect_err("creation must panic at the call site");
  let message = panic.downcast_ref::<String>().map(String::as_str).or_else(|| panic.downcast_ref::<&str>().copied());
  assert!(message.is_some_and(|message| message.contains(diagnostic)), "{message:?}");
}

fn exercise_named_system_entry(spawn: impl Fn(&mut ActorSystem, Props, &str) -> Result<ActorRef, ActorCreationError>) {
  for (id, invalid, rejected_starts) in invalid_recipes(true) {
    let mut system = system();
    let accepted_starts = Arc::new(AtomicUsize::new(0));
    let name = "candidate";
    let rejected = spawn(&mut system, invalid.clone(), name);
    let accepted = spawn(&mut system, counting_props(&accepted_starts), name);
    let duplicate = spawn(&mut system, invalid, name);
    system.run_until_idle();

    assert_configuration(rejected, id);
    let accepted = accepted.expect("retry with valid Props must create the child");
    assert_eq!(accepted.path().name(), name);
    assert_invalid_name(duplicate, InvalidActorNameError::name_taken(name));
    assert_eq!(rejected_starts.load(Ordering::SeqCst), 0);
    assert_eq!(accepted_starts.load(Ordering::SeqCst), 1);

    system.stop(&accepted);
    system.run_until_idle();
    assert!(spawn(&mut system, Props::empty(), name).is_ok());
  }
}

#[test]
fn system_actor_of_named_checks_configuration() {
  exercise_named_system_entry(|system, props, name| system.actor_of_named(props, name));
}

#[test]
fn system_try_actor_of_checks_configuration() {
  exercise_named_system_entry(|system, props, name| system.try_actor_of(props, Some(name)));
}

#[test]
fn none_is_invalid_for_actor_of_named_and_requests_a_generated_name_for_try_actor_of() {
  let mut system = system();
  assert_invalid_name(
    system.actor_of_named(Props::empty().with_mailbox(UNKNOWN_MAILBOX), None::<&str>),
    InvalidActorNameError::null_name(),
  );
  let actor = system.try_actor_of(Props::empty(), None).expect("None generates a name");
  assert!(actor.path().name().starts_with('$'));
}

#[test]
fn system_accepts_dispatcher_definitions_aliases_and_equivalent_defaults() {
  let mut settings = DispatchSettings::new();
  settings
    .define_dispatcher("defined-dispatcher", MailboxDefinition::default())
    .alias_dispatcher("first-alias", "defined-dispatcher")
    .alias_dispatcher("second-alias", "first-alias")
    .define_mailbox("registered-mailbox", MailboxDefinition::default());
  let setup = ActorSystemSetup::empty().with_setup(settings);
  let mut system = ActorSystem::with_setup("ConfiguredCreation", Arc::new(ChannelBoundary::new()), setup);

  for dispatcher in [None, Some(DEFAULT_DISPATCHER_ID), Some("defined-dispatcher"), Some("second-alias"), Some("")] {
    for mailbox in [
      None,
      Some(""),
      Some("pekko.actor.default-mailbox"),
      Some("unbounded"),
      Some("pekko.actor.mailbox.unbounded-queue-based"),
      Some("pekko.actor.mailbox.bounded-queue-based"),
      Some("pekko.actor.mailbox.unbounded-deque-based"),
      Some("pekko.actor.mailbox.bounded-deque-based"),
      Some("pekko.actor.mailbox.unbounded-control-aware-queue-based"),
      Some("pekko.actor.mailbox.bounded-control-aware-queue-based"),
      Some("pekko.actor.mailbox.logger-queue"),
      Some("bounded-capacity:1"),
      Some("registered-mailbox"),
    ] {
      let starts = Arc::new(AtomicUsize::new(0));
      let mut props = counting_props(&starts);
      if let Some(dispatcher) = dispatcher {
        props = props.with_dispatcher(dispatcher);
      }
      if let Some(mailbox) = mailbox {
        props = props.with_mailbox(mailbox);
      }
      let result = system.try_actor_of(props, None);
      system.run_until_idle();
      assert!(result.is_ok(), "{dispatcher:?}, {mailbox:?}: {result:?}");
      assert_eq!(starts.load(Ordering::SeqCst), 1);
    }
  }
}

#[test]
fn fixture_dispatchers_are_unknown_in_an_unconfigured_system() {
  let mut system = system();
  for id in ["pinned-dispatcher", "test-dispatcher"] {
    assert_configuration(system.actor_of_named(Props::empty().with_dispatcher(id), "candidate"), id);
  }
}

#[test]
fn builtin_dispatcher_names_and_parent_inheritance_are_supported_while_unknown_mailbox_is_rejected() {
  let mut system = system();
  for (idx, id) in
    ["pekko.actor.internal-dispatcher", "pekko.actor.default-blocking-io-dispatcher", ".."].iter().enumerate()
  {
    let name = format!("builtin-{idx}");
    assert!(
      system.actor_of_named(Props::empty().with_dispatcher(id), &name).is_ok(),
      "expected built-in dispatcher [{id}] to be accepted"
    );
  }
}

#[test]
fn builtin_bounded_mailbox_name_is_accepted_without_explicit_configuration() {
  let mut system = system();
  assert!(system.actor_of_named(Props::empty().with_mailbox("bounded"), "candidate").is_ok());
}

// `Mailboxes.lookupConfigurator` (`Mailboxes.scala:220-226`) turns a
// `bounded-capacity:N` name into `BoundedMailbox(N, Duration.Zero)` without
// reading the configuration: the queue holds N messages whatever
// `default-mailbox` sets, and with a zero push time-out the next one goes to
// dead letters on the sender's thread (`Mailbox.scala:584-591`).
#[test]
fn bounded_capacity_names_make_a_bounded_queue_of_that_capacity() {
  struct Probe(usize);
  struct Silent;

  impl Actor for Silent {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  let mut settings = DispatchSettings::new();
  settings
    .define_mailbox("pekko.actor.default-mailbox", MailboxDefinition::bounded(2, 0))
    .set_mailbox_kind("pekko.actor.default-mailbox", MailboxKind::Unbounded);
  let setup = ActorSystemSetup::empty().with_setup(settings);
  let mut system = ActorSystem::with_setup("BoundedCapacityNames", Arc::new(ChannelBoundary::new()), setup);
  let refused = Arc::new(Mutex::new(Vec::new()));
  let seen = Arc::clone(&refused);
  let listener = system.function_ref("refused", move |_: Option<&ActorRef>, message: Message| {
    if let Some(probe) =
      message.downcast_ref::<DeadLetter>().and_then(|letter| letter.message().downcast_ref::<Probe>())
    {
      seen.lock().unwrap().push(probe.0);
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
  for capacity in [1, 3, 5] {
    let name = format!("bounded-capacity:{capacity}");
    let actor = system
      .try_actor_of(Props::new(|| Silent).with_mailbox(&name), None)
      .expect("a bounded-capacity name is built in");
    for position in 1..=capacity + 1 {
      actor.tell(Probe(position), actor.clone());
    }
    system.run_until_idle();
    assert_eq!(std::mem::take(&mut *refused.lock().unwrap()), vec![capacity + 1], "{name}");
  }
}

// `Mailboxes.lookupConfigurator` (`Mailboxes.scala:220-226`) reads the capacity
// of a `bounded-capacity:` name with `id.split(':')(1).toInt`, and
// `BoundedMailbox` (`Mailbox.scala:737`) refuses a negative one, so a missing,
// non-numeric, out-of-range or negative capacity throws inside
// `ActorRefProvider.actorOf`, which wraps it in a `ConfigurationException`
// (`ActorRefProvider.scala:713-725`). A capacity of zero passes the lookup, and
// the `LinkedBlockingQueue` of the mailbox refuses it when the mailbox is
// created, inside the same `try`.
#[test]
fn malformed_bounded_capacity_names_are_configuration_errors() {
  let mut system = system();
  for id in [
    "bounded-capacity:",
    "bounded-capacity:x",
    "bounded-capacity:-1",
    "bounded-capacity:0",
    "bounded-capacity:2147483648",
  ] {
    assert_configuration(system.actor_of_named(Props::empty().with_mailbox(id), "candidate"), id);
  }
}

#[test]
fn invalid_dispatcher_aliases_are_configuration_errors() {
  let mut settings = DispatchSettings::new();
  settings
    .alias_dispatcher("first", "second")
    .alias_dispatcher("second", "first")
    .alias_dispatcher("missing-target", "not-defined")
    .define_dispatcher("defined", MailboxDefinition::default());
  for index in 0..100 {
    let target = if index == 0 { "defined".to_string() } else { format!("depth-{}", index - 1) };
    settings.alias_dispatcher(&format!("depth-{index}"), &target);
  }
  let setup = ActorSystemSetup::empty().with_setup(settings);
  let mut system = ActorSystem::with_setup("InvalidDispatcherAliases", Arc::new(ChannelBoundary::new()), setup);
  for id in ["first", "missing-target", "depth-99"] {
    assert_configuration(system.try_actor_of(Props::empty().with_dispatcher(id), Some("candidate")), id);
  }
}

#[test]
fn cross_table_dispatcher_alias_to_default_is_accepted_at_all_entries() {
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher("alias-default", DEFAULT_DISPATCHER_ID);
  let setup = ActorSystemSetup::empty().with_setup(settings);
  let mut system = ActorSystem::with_setup("CrossTableDefaultAlias", Arc::new(ChannelBoundary::new()), setup);

  let named_starts = Arc::new(AtomicUsize::new(0));
  let try_starts = Arc::new(AtomicUsize::new(0));
  let context_starts = Arc::new(AtomicUsize::new(0));
  let weak_starts = Arc::new(AtomicUsize::new(0));

  let parent = system.actor_of(parent_props(SupervisorStrategy::default_strategy()));
  let weak = system.downgrade();

  let named = system.actor_of_named(counting_props(&named_starts).with_dispatcher("alias-default"), "named");
  let tried = system.try_actor_of(counting_props(&try_starts).with_dispatcher("alias-default"), Some("tried"));
  let ctx_props = counting_props(&context_starts).with_dispatcher("alias-default");
  let from_context = in_context(&mut system, &parent, move |context| context.actor_of(ctx_props.clone(), "ctx-child"));
  let from_weak = weak.try_spawn_child(
    &parent,
    counting_props(&weak_starts).with_dispatcher("alias-default"),
    Some("weak-child"),
    SupervisorStrategy::default_strategy(),
  );
  system.run_until_idle();

  assert!(named.is_ok(), "actor_of_named rejected default alias: {named:?}");
  assert!(tried.is_ok(), "try_actor_of rejected default alias: {tried:?}");
  assert!(from_context.is_ok(), "ActorContext::actor_of rejected default alias: {from_context:?}");
  assert!(from_weak.is_ok(), "WeakActorSystem::try_spawn_child rejected default alias: {from_weak:?}");
  assert_eq!(named_starts.load(Ordering::SeqCst), 1);
  assert_eq!(try_starts.load(Ordering::SeqCst), 1);
  assert_eq!(context_starts.load(Ordering::SeqCst), 1);
  assert_eq!(weak_starts.load(Ordering::SeqCst), 1);
}

#[test]
fn cross_table_multihop_dispatcher_alias_to_registered_dispatcher_is_accepted() {
  let dispatchers =
    Dispatchers::new(vec![DispatcherConfig { id: "custom-pinned".to_string(), kind: DispatcherKind::Pinned }]);
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher("a1", "a2").alias_dispatcher("a2", "custom-pinned");
  let setup = ActorSystemSetup::empty().with_setup(dispatchers).with_setup(settings);
  let mut system = ActorSystem::with_setup("CrossTableMultiHopAlias", Arc::new(ChannelBoundary::new()), setup);

  let starts = Arc::new(AtomicUsize::new(0));
  let created = system.actor_of_named(counting_props(&starts).with_dispatcher("a1"), "worker");
  system.run_until_idle();

  assert!(created.is_ok(), "multi-hop cross-table alias must be accepted: {created:?}");
  assert_eq!(starts.load(Ordering::SeqCst), 1);
}

#[test]
fn cross_table_broken_dispatcher_aliases_are_rejected_without_side_effects() {
  let dispatchers =
    Dispatchers::new(vec![DispatcherConfig { id: "custom-pinned".to_string(), kind: DispatcherKind::Pinned }]);
  let mut settings = DispatchSettings::new();
  settings
    .alias_dispatcher("broken-target", "neither-table")
    .alias_dispatcher("cycle-a", "cycle-b")
    .alias_dispatcher("cycle-b", "cycle-a");
  for index in 0..=20 {
    let target = if index == 0 { "custom-pinned".to_string() } else { format!("deep-{}", index - 1) };
    settings.alias_dispatcher(&format!("deep-{index}"), &target);
  }
  let setup = ActorSystemSetup::empty().with_setup(dispatchers).with_setup(settings);
  let mut system = ActorSystem::with_setup("CrossTableBrokenAliases", Arc::new(ChannelBoundary::new()), setup);

  for (name, id) in [("missing", "broken-target"), ("cycle", "cycle-a"), ("too-deep", "deep-20")] {
    let rejected_starts = Arc::new(AtomicUsize::new(0));
    let accepted_starts = Arc::new(AtomicUsize::new(0));
    let rejected = system.actor_of_named(counting_props(&rejected_starts).with_dispatcher(id), name);
    let accepted = system.actor_of_named(counting_props(&accepted_starts), name);
    system.run_until_idle();

    assert_configuration(rejected, id);
    assert!(accepted.is_ok(), "retry after broken alias rejection must succeed: {accepted:?}");
    assert_eq!(rejected_starts.load(Ordering::SeqCst), 0);
    assert_eq!(accepted_starts.load(Ordering::SeqCst), 1);
  }
}

#[test]
fn cross_table_alias_to_balancing_dispatcher_is_rejected_for_router_head() {
  let dispatchers = Dispatchers::new(vec![DispatcherConfig { id: "bal".to_string(), kind: DispatcherKind::Balancing }]);
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher("bal-alias", "bal");
  let setup = ActorSystemSetup::empty().with_setup(dispatchers).with_setup(settings);
  let mut system = ActorSystem::with_setup("CrossTableBalancingRouter", Arc::new(ChannelBoundary::new()), setup);

  let router = RouterConfig::new(PoolKind::RoundRobin, 5).with_router_dispatcher("bal-alias");
  let error = match system.actor_of_named(Props::empty().with_router(router), "router") {
    | Err(ActorCreationError::Configuration(error)) => error,
    | other => panic!("expected ConfigurationError for aliased balancing router head, got {other:?}"),
  };
  assert_eq!(
    error.to_string(),
    "configuration problem while creating [fraktor://CrossTableBalancingRouter/user/router] with router dispatcher [bal-alias] and mailbox [pekko.actor.default-mailbox] and routee dispatcher [pekko.actor.default-dispatcher] and mailbox [pekko.actor.default-mailbox]"
  );
  let source = error.source().expect("balancing router head refusal must carry inner RoutedActorRef cause").to_string();
  assert!(
    source.starts_with("Configuration for Actor[fraktor://CrossTableBalancingRouter/user/router#")
      && source.ends_with(
        "] is invalid - you can not use a 'BalancingDispatcher' as a Router's dispatcher, you can however use it for the routees."
      ),
    "unexpected source: {source}"
  );
}

#[test]
fn unknown_mailbox_wraps_inner_cause_in_configuration_exception_and_creation_error() {
  let mut system = ActorSystem::new("ConfigurationErrorChain", Arc::new(ChannelBoundary::new()));
  let creation_error = system
    .actor_of_named(Props::empty().with_mailbox(UNKNOWN_MAILBOX), "candidate")
    .expect_err("unknown mailbox must fail");

  let expected_outer = "configuration problem while creating [fraktor://ConfigurationErrorChain/user/candidate] with dispatcher [pekko.actor.default-dispatcher] and mailbox [missing-mailbox]";
  let expected_inner = "Mailbox Type [missing-mailbox] not configured";

  assert_eq!(creation_error.to_string(), expected_outer);
  let forwarded_source =
    creation_error.source().expect("ActorCreationError::source must forward ConfigurationError::source");
  assert_eq!(forwarded_source.to_string(), expected_inner);

  match creation_error {
    | ActorCreationError::Configuration(config_error) => {
      assert_eq!(config_error.to_string(), expected_outer);
      let inner = config_error.source().expect("ConfigurationError::source must hold the mailbox error");
      assert_eq!(inner.to_string(), expected_inner);
      assert!(inner.source().is_none());
      assert!(
        format!("{config_error:?}").contains(expected_inner),
        "Debug output must include inner cause: {config_error:?}"
      );
    },
    | other => panic!("expected Configuration variant, got {other:?}"),
  }
}

#[test]
fn broken_dispatcher_alias_wraps_inner_cause_in_configuration_exception_and_creation_error() {
  let mut settings = DispatchSettings::new();
  settings
    .define_dispatcher("defined", MailboxDefinition::default())
    .alias_dispatcher("dangling", "not-defined")
    .alias_dispatcher("cycle-a", "cycle-b")
    .alias_dispatcher("cycle-b", "cycle-a");
  for index in 0..=20 {
    let target = if index == 0 { "defined".to_string() } else { format!("depth-{}", index - 1) };
    settings.alias_dispatcher(&format!("depth-{index}"), &target);
  }
  let setup = ActorSystemSetup::empty().with_setup(settings);
  let mut system = ActorSystem::with_setup("ConfigurationErrorChain", Arc::new(ChannelBoundary::new()), setup);

  let cases = [
    ("dangling", "dispatcher/mailbox alias target [not-defined] is not defined"),
    ("cycle-a", "dispatcher/mailbox alias cycle at [cycle-a]"),
    ("depth-20", "dispatcher/mailbox alias chain from [depth-20] exceeds 20 steps"),
  ];
  for (alias, expected_inner) in cases {
    let creation_error = system
      .actor_of_named(Props::empty().with_dispatcher(alias), "candidate")
      .expect_err("broken dispatcher alias must fail");
    let expected_outer = format!(
      "configuration problem while creating [fraktor://ConfigurationErrorChain/user/candidate] with dispatcher [{alias}] and mailbox [pekko.actor.default-mailbox]"
    );

    assert_eq!(creation_error.to_string(), expected_outer);
    let forwarded_source =
      creation_error.source().expect("ActorCreationError::source must forward ConfigurationError::source");
    assert_eq!(forwarded_source.to_string(), expected_inner);

    match creation_error {
      | ActorCreationError::Configuration(config_error) => {
        assert_eq!(config_error.to_string(), expected_outer);
        let inner = config_error.source().expect("ConfigurationError::source must hold alias error");
        assert_eq!(inner.to_string(), expected_inner);
        assert!(inner.source().is_none());
        assert!(
          format!("{config_error:?}").contains(expected_inner),
          "Debug output must include inner cause: {config_error:?}"
        );
      },
      | other => panic!("expected Configuration variant for {alias}, got {other:?}"),
    }
  }
}

#[test]
fn undefined_dispatcher_has_no_source_and_preserves_debug_format() {
  let mut system = ActorSystem::new("ConfigurationErrorChain", Arc::new(ChannelBoundary::new()));
  let creation_error = system
    .actor_of_named(Props::empty().with_dispatcher(UNKNOWN_DISPATCHER), "candidate")
    .expect_err("undefined dispatcher must fail");

  let expected =
    "Dispatcher [missing-dispatcher] not configured for path fraktor://ConfigurationErrorChain/user/candidate";
  assert_eq!(creation_error.to_string(), expected);
  assert!(creation_error.source().is_none(), "hasDispatcher failure must not have a source");

  match creation_error {
    | ActorCreationError::Configuration(config_error) => {
      assert_eq!(config_error.to_string(), expected);
      assert!(config_error.source().is_none());
      assert_eq!(format!("{config_error:?}"), format!("ConfigurationError({expected:?})"));
    },
    | other => panic!("expected Configuration variant, got {other:?}"),
  }

  let invalid_name = system.actor_of_named(Props::empty(), "").expect_err("empty name must fail");
  assert!(invalid_name.source().is_none());
  system.terminate_and_run();
  let spawn_refusal = system.actor_of_named(Props::empty(), "late").expect_err("terminated system must fail");
  assert!(spawn_refusal.source().is_none());
}

#[test]
fn configuration_exception_with_source_preserves_equality_debug_and_error_chain() {
  let leaf = ConfigurationError::new("leaf".to_string());
  let wrapped = ConfigurationError::with_source("outer".to_string(), leaf.clone());
  let plain = ConfigurationError::new("outer".to_string());

  assert_ne!(wrapped, plain);
  assert_eq!(wrapped, ConfigurationError::with_source("outer".to_string(), leaf));
  assert_eq!(wrapped.to_string(), "outer");
  assert_eq!(wrapped.source().map(ToString::to_string).as_deref(), Some("leaf"));
  assert_eq!(format!("{plain:?}"), "ConfigurationError(\"outer\")");
  assert_eq!(format!("{wrapped:?}"), "ConfigurationError(\"outer\", ConfigurationError(\"leaf\"))");

  let creation_error = ActorCreationError::from(wrapped);
  assert_eq!(creation_error.source().map(ToString::to_string).as_deref(), Some("leaf"));
}

#[test]
fn system_actor_of_panics_on_invalid_configuration_without_starting() {
  for (id, invalid, rejected_starts) in invalid_recipes(false) {
    let mut system = system();
    let accepted_starts = Arc::new(AtomicUsize::new(0));
    let rejected = catch_unwind(AssertUnwindSafe(|| system.actor_of(invalid)));
    system.actor_of(counting_props(&accepted_starts));
    system.run_until_idle();

    assert_panic(rejected, id);
    assert_eq!(rejected_starts.load(Ordering::SeqCst), 0);
    assert_eq!(accepted_starts.load(Ordering::SeqCst), 1);
  }
}

type ContextAction = Box<dyn Fn(&mut ActorContext<'_>) + Send + Sync>;

struct Parent(SupervisorStrategy);

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    message.downcast_ref::<ContextAction>().expect("a context action")(context);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.0.clone()
  }
}

fn parent_props(strategy: SupervisorStrategy) -> Props {
  Props::new(move || Parent(strategy.clone()))
}

fn in_context<T: Send + 'static>(
  system: &mut ActorSystem,
  parent: &ActorRef,
  action: impl Fn(&mut ActorContext<'_>) -> T + Send + Sync + 'static,
) -> T {
  let (reply, results) = mpsc::channel();
  let request: ContextAction = Box::new(move |context| reply.send(action(context)).unwrap());
  parent.tell(request, parent.clone());
  system.run_until_idle();
  results.try_recv().expect("the parent must report the outcome of the call")
}

#[test]
fn context_actor_of_reports_both_variants_and_allows_same_name_retry() {
  for (id, invalid, rejected_starts) in invalid_recipes(true) {
    let mut system = system();
    let parent = system.actor_of(parent_props(SupervisorStrategy::one_for_one(3)));
    let accepted_starts = Arc::new(AtomicUsize::new(0));
    let good = counting_props(&accepted_starts);
    let (rejected, slot, accepted, duplicate) = in_context(&mut system, &parent, move |context| {
      let rejected = context.actor_of(invalid.clone(), "candidate");
      let slot = context.child("candidate");
      let accepted = context.actor_of(good.clone(), "candidate");
      let duplicate = context.actor_of(invalid.clone(), "candidate");
      (rejected, slot, accepted, duplicate)
    });

    assert_configuration(rejected, id);
    assert!(slot.is_none(), "configuration rejection left a child registered");
    let accepted = accepted.expect("same name is free after configuration rejection");
    assert_invalid_name(duplicate, InvalidActorNameError::name_taken("candidate"));
    assert_eq!(rejected_starts.load(Ordering::SeqCst), 0);
    assert_eq!(accepted_starts.load(Ordering::SeqCst), 1);

    system.stop(&accepted);
    system.run_until_idle();
    assert!(in_context(&mut system, &parent, |context| context.actor_of(Props::empty(), "candidate")).is_ok());
  }
}

#[test]
fn context_actor_of_inherits_the_parents_strategy() {
  let mut system = system();
  let seen = Arc::new(AtomicUsize::new(0));
  let decisions = Arc::clone(&seen);
  let strategy = SupervisorStrategy::one_for_one(3).with_decider(move |_, _| {
    decisions.fetch_add(1, Ordering::SeqCst);
    Directive::Stop
  });
  let parent = system.actor_of(parent_props(strategy));
  let child = in_context(&mut system, &parent, |context| context.actor_of(Props::empty(), "candidate")).unwrap();
  child.tell(Kill, parent);
  system.run_until_idle();
  assert_eq!(seen.load(Ordering::SeqCst), 1);
  assert!(system.is_actor_terminated(&child));
}

#[test]
fn context_actor_of_configuration_rejection_does_not_report_a_failed_termination_hook() {
  let mut spec = FraktorSpec::new("ChildTerminationHook");
  let system = spec.system_mut();
  let (send, recv) = mpsc::channel();
  let strategy = SupervisorStrategy::one_for_one(3).with_child_terminated(move |context, child, _| {
    if child.path().name() == "child" {
      let rejected = context.actor_of(Props::empty().with_mailbox(UNKNOWN_MAILBOX), "replacement");
      send.send(rejected).unwrap();
    }
  });
  let parent = system.actor_of(parent_props(strategy));
  let child = in_context(system, &parent, |context| context.actor_of(Props::empty(), "child")).unwrap();
  let weak = system.downgrade();
  let filter = EventFilter::error().with_message("handleChildTerminated failed").with_occurrences(0);
  EventFilter::intercept(&filter, system, move || {
    weak.stop(&child);
    weak.run_until_idle();
  });
  assert_configuration(recv.try_recv().unwrap(), UNKNOWN_MAILBOX);
}

/// `actorOf` looks at the form of the name, then `makeChild` at the parent, and
/// the provider at the recipe (`dungeon/Children.scala:61-62, 313-329`).
#[test]
fn context_actor_of_reports_an_invalid_name_then_termination_then_configuration() {
  let mut spec = FraktorSpec::new("ChildTerminationHook");
  let system = spec.system_mut();
  let (send, recv) = mpsc::channel();
  let strategy = SupervisorStrategy::one_for_one(3).with_child_terminated(move |context, _, _| {
    for name in ["", "late"] {
      send.send(context.actor_of(Props::empty().with_dispatcher(UNKNOWN_DISPATCHER), name)).unwrap();
    }
  });
  let parent = system.actor_of(parent_props(strategy));
  in_context(system, &parent, |context| context.actor_of(Props::empty(), "child")).unwrap();
  let weak = system.downgrade();
  let filter = EventFilter::of::<ActorSpawnError>().with_message("handleChildTerminated failed").with_occurrences(1);
  EventFilter::intercept(&filter, system, move || {
    weak.stop(&parent);
    weak.run_until_idle();
  });
  assert_invalid_name(recv.try_recv().unwrap(), InvalidActorNameError::empty_name());
  assert_spawn_refused(recv.try_recv().unwrap(), ActorSpawnError::Terminating);
}

#[test]
fn actor_creation_error_distinguishes_invalid_name_spawn_refusal_and_configuration() {
  let mut system = system();
  system.actor_of_named(Props::empty(), "occupied").unwrap();

  assert_invalid_name(system.actor_of_named(Props::empty(), ""), InvalidActorNameError::empty_name());
  assert_invalid_name(system.actor_of_named(Props::empty(), "occupied"), InvalidActorNameError::name_taken("occupied"));
  assert_configuration(
    system.actor_of_named(Props::empty().with_dispatcher(UNKNOWN_DISPATCHER), "bad-cfg"),
    UNKNOWN_DISPATCHER,
  );

  system.terminate_and_run();
  for result in [
    system.actor_of_named(Props::empty(), "after-stop"),
    system.try_actor_of(Props::empty(), Some("after-stop")),
    system.try_actor_of(Props::empty(), None),
  ] {
    let error = result.as_ref().expect_err("terminated system must refuse creation");
    assert_eq!(error.to_string(), "cannot create children while terminating or terminated");
    assert_spawn_refused(result, ActorSpawnError::Terminating);
  }
}

fn exercise_anonymous_context_entry(id: &str, configure: fn(Props, &str) -> Props) {
  let mut system = system();
  let parent = system.actor_of(parent_props(SupervisorStrategy::default_strategy()));
  let rejected_starts = Arc::new(AtomicUsize::new(0));
  let accepted_starts = Arc::new(AtomicUsize::new(0));
  let invalid = configure(counting_props(&rejected_starts), id);
  let good = counting_props(&accepted_starts);
  let rejected = in_context(&mut system, &parent, move |context| {
    let rejected = catch_unwind(AssertUnwindSafe(|| {
      context.actor_of_with_strategy(invalid.clone(), SupervisorStrategy::default_strategy())
    }));
    context.actor_of_with_strategy(good.clone(), SupervisorStrategy::default_strategy());
    rejected
  });
  assert_panic(rejected, id);
  assert_eq!(rejected_starts.load(Ordering::SeqCst), 0);
  assert_eq!(accepted_starts.load(Ordering::SeqCst), 1);
}

#[test]
fn context_actor_of_with_strategy_panics_on_invalid_dispatcher() {
  exercise_anonymous_context_entry(UNKNOWN_DISPATCHER, |props, id| props.with_dispatcher(id));
}

#[test]
fn context_actor_of_with_strategy_panics_on_invalid_mailbox() {
  exercise_anonymous_context_entry(UNKNOWN_MAILBOX, |props, id| props.with_mailbox(id));
}

#[test]
fn weak_try_spawn_child_checks_configuration() {
  for (id, invalid, rejected_starts) in invalid_recipes(true) {
    let mut system = system();
    let parent = system.actor_of(Props::empty());
    let weak = system.downgrade();
    let spawn = |props| weak.try_spawn_child(&parent, props, Some("candidate"), SupervisorStrategy::default_strategy());
    let accepted_starts = Arc::new(AtomicUsize::new(0));
    let rejected = spawn(invalid.clone());
    let accepted = spawn(counting_props(&accepted_starts));
    let duplicate = spawn(invalid);
    system.run_until_idle();

    assert_configuration(rejected, id);
    let accepted = accepted.expect("retry with valid Props must create the child");
    assert_invalid_name(duplicate, InvalidActorNameError::name_taken("candidate"));
    assert_eq!(rejected_starts.load(Ordering::SeqCst), 0);
    assert_eq!(accepted_starts.load(Ordering::SeqCst), 1);
    system.stop(&accepted);
    system.run_until_idle();
    assert!(spawn(Props::empty()).is_ok());
  }
}

#[test]
fn weak_spawn_child_panics_on_invalid_configuration() {
  for (id, invalid, rejected_starts) in invalid_recipes(false) {
    let mut system = system();
    let parent = system.actor_of(Props::empty());
    let weak = system.downgrade();
    let spawn = |props| weak.spawn_child(&parent, props, Some("candidate"), SupervisorStrategy::default_strategy());
    let accepted_starts = Arc::new(AtomicUsize::new(0));
    let rejected = catch_unwind(AssertUnwindSafe(|| spawn(invalid.clone())));
    assert_panic(rejected, id);
    let accepted = spawn(counting_props(&accepted_starts));
    assert_panic(
      catch_unwind(AssertUnwindSafe(|| spawn(invalid))),
      &InvalidActorNameError::name_taken("candidate").to_string(),
    );
    system.run_until_idle();

    assert_eq!(rejected_starts.load(Ordering::SeqCst), 0);
    assert_eq!(accepted_starts.load(Ordering::SeqCst), 1);
    system.stop(&accepted);
    system.run_until_idle();
    assert_eq!(spawn(Props::empty()).path().name(), "candidate");
  }
}

#[test]
fn both_weak_child_entries_prioritize_a_top_level_name_under_the_user_guardian() {
  let mut system = system();
  let top = system.actor_of_named(Props::empty(), "occupied").unwrap();
  let guardian = system.resolve_actor_ref(&top.path().parent());
  let weak = system.downgrade();
  let props = Props::empty().with_dispatcher(UNKNOWN_DISPATCHER).with_mailbox(UNKNOWN_MAILBOX);
  let expected = InvalidActorNameError::name_taken("occupied");
  assert_invalid_name(
    weak.try_spawn_child(&guardian, props.clone(), Some("occupied"), SupervisorStrategy::default_strategy()),
    expected.clone(),
  );
  assert_panic(
    catch_unwind(AssertUnwindSafe(|| {
      weak.spawn_child(&guardian, props, Some("occupied"), SupervisorStrategy::default_strategy())
    })),
    &expected.to_string(),
  );
}

#[test]
fn explicit_strategy_precedence_depends_on_the_parent_for_each_child_entry() {
  for spawn in ["weak.try_spawn_child", "weak.spawn_child", "context.actor_of_with_strategy"] {
    for nested in [false, true] {
      let mut system = system();
      let governing = SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Stop);
      let explicit = SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Restart);
      let weak = system.downgrade();
      let parent = if nested {
        let grandparent = system.actor_of(Props::empty());
        weak.spawn_child(&grandparent, parent_props(governing), Some("parent"), SupervisorStrategy::default_strategy())
      } else {
        system.actor_of(parent_props(governing))
      };
      let starts = Arc::new(AtomicUsize::new(0));
      let child_props = counting_props(&starts);
      let child = match spawn {
        | "weak.try_spawn_child" => weak.try_spawn_child(&parent, child_props, Some("child"), explicit).unwrap(),
        | "weak.spawn_child" => weak.spawn_child(&parent, child_props, Some("child"), explicit),
        | _ => in_context(&mut system, &parent, move |context| {
          context.actor_of_with_strategy(child_props.clone(), explicit.clone())
        }),
      };
      system.run_until_idle();
      child.tell(Kill, parent);
      system.run_until_idle();
      assert_eq!(system.is_actor_terminated(&child), !nested, "{spawn}, nested={nested}");
      assert_eq!(starts.load(Ordering::SeqCst), if nested { 2 } else { 1 }, "{spawn}, nested={nested}");
    }
  }
}

#[test]
fn weak_child_entries_apply_the_guardian_strategy_under_the_user_guardian() {
  for fallible in [false, true] {
    let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(|| {
      SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Stop)
    }));
    let mut system = ActorSystem::with_setup("WeakChildStrategies", Arc::new(ChannelBoundary::new()), setup);
    let top = system.actor_of_named(Props::empty(), "top").unwrap();
    let guardian = system.resolve_actor_ref(&top.path().parent());
    let starts = Arc::new(AtomicUsize::new(0));
    let weak = system.downgrade();
    let explicit = SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Restart);
    let props = counting_props(&starts);
    let child = if fallible {
      weak.try_spawn_child(&guardian, props, Some("child"), explicit).unwrap()
    } else {
      weak.spawn_child(&guardian, props, Some("child"), explicit)
    };
    system.run_until_idle();
    child.tell(Kill, guardian);
    system.run_until_idle();
    assert!(system.is_actor_terminated(&child), "the guardian stops it, fallible={fallible}");
    assert_eq!(starts.load(Ordering::SeqCst), 1, "fallible={fallible}");
  }
}

fn router_dispatcher_configs() -> Vec<DispatcherConfig> {
  vec![
    DispatcherConfig { id: "balancing-dispatcher".to_string(), kind: DispatcherKind::Balancing },
    DispatcherConfig { id: "pinned-dispatcher".to_string(), kind: DispatcherKind::Pinned },
  ]
}

fn router_system() -> ActorSystem {
  let setup = ActorSystemSetup::empty().with_setup(Dispatchers::new(router_dispatcher_configs()));
  ActorSystem::with_setup("ChildRouterConfiguration", Arc::new(ChannelBoundary::new()), setup)
}

fn router_config(pool: PoolKind, head: Option<&str>) -> RouterConfig {
  {
    let mut config = RouterConfig::new(pool, 5);
    config.router_dispatcher = head.map(str::to_string);
    config
  }
}

fn all_pool_kinds() -> [PoolKind; 5] {
  [
    PoolKind::RoundRobin,
    PoolKind::Broadcast,
    PoolKind::Random,
    PoolKind::SmallestMailbox,
    PoolKind::ScatterGatherFirstCompleted { within: Duration::from_secs(2) },
  ]
}

fn broken_empty_router_alias_settings() -> [(&'static str, DispatchSettings); 3] {
  let mut missing = DispatchSettings::new();
  missing.alias_dispatcher("", "missing-target");
  let mut cyclic = DispatchSettings::new();
  cyclic.alias_dispatcher("", "cycle").alias_dispatcher("cycle", "");
  let mut overlong = DispatchSettings::new();
  overlong.alias_dispatcher("", "link-0");
  for index in 0..21 {
    overlong.alias_dispatcher(&format!("link-{index}"), &format!("link-{}", index + 1));
  }
  overlong.define_dispatcher("link-21", MailboxDefinition::bounded(3, 5));
  [("missing target", missing), ("cycle", cyclic), ("overlong chain", overlong)]
}

struct RouteeProbe {
  starts: Arc<AtomicUsize>,
  received: Arc<AtomicUsize>,
}

impl Actor for RouteeProbe {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    self.received.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn pre_start(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.starts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

struct UnhandledCollector(mpsc::Sender<UnhandledMessage>);

impl Actor for UnhandledCollector {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(unhandled) = message.downcast_ref::<UnhandledMessage>() {
      self.0.send(unhandled.clone()).unwrap();
    };
    Ok(())
  }
}

#[test]
fn context_actor_of_rejects_balancing_router_head_for_all_pools_without_reserving_or_starting() {
  for pool in all_pool_kinds() {
    let mut system = router_system();
    let parent = system.actor_of(parent_props(SupervisorStrategy::one_for_one(3)));
    let rejected_starts = Arc::new(AtomicUsize::new(0));
    let accepted_starts = Arc::new(AtomicUsize::new(0));
    let invalid = counting_props(&rejected_starts).with_router(router_config(pool, Some("balancing-dispatcher")));
    let good = counting_props(&accepted_starts);

    let (rejected, slot, accepted) = in_context(&mut system, &parent, move |context| {
      let rejected = context.actor_of(invalid.clone(), "router");
      let slot = context.child("router");
      let accepted = context.actor_of(good.clone(), "router");
      (rejected, slot, accepted)
    });

    assert_configuration(rejected, "with router dispatcher [balancing-dispatcher]");
    assert!(slot.is_none(), "configuration rejection left a child registered");
    assert!(accepted.is_ok(), "same name must remain free after router rejection");
    assert_eq!(rejected_starts.load(Ordering::SeqCst), 0);
    assert_eq!(accepted_starts.load(Ordering::SeqCst), 1);
  }
}

#[test]
fn context_actor_of_checks_router_routee_before_head_and_reports_child_path() {
  let mut system = router_system();
  let parent = system.actor_of_named(parent_props(SupervisorStrategy::one_for_one(3)), "parent").unwrap();
  let expected_child_path = parent.path().with_child("router").to_string();

  let (missing_routee, missing_head, both_missing, slot) = in_context(&mut system, &parent, |context| {
    let missing_routee = context.actor_of(
      Props::empty().with_dispatcher("missing-routee").with_router(router_config(PoolKind::RoundRobin, None)),
      "router",
    );
    let missing_head =
      context.actor_of(Props::empty().with_router(router_config(PoolKind::RoundRobin, Some("missing-head"))), "router");
    let both_missing = context.actor_of(
      Props::empty()
        .with_dispatcher("missing-routee")
        .with_router(router_config(PoolKind::RoundRobin, Some("missing-head"))),
      "router",
    );
    let slot = context.child("router");
    (missing_routee, missing_head, both_missing, slot)
  });

  assert_configuration(
    missing_routee,
    &format!("Dispatcher [missing-routee] not configured for routees of {expected_child_path}"),
  );
  assert_configuration(
    missing_head,
    &format!("Dispatcher [pekko.actor.default-dispatcher] not configured for router of {expected_child_path}"),
  );
  assert_configuration(
    both_missing,
    &format!("Dispatcher [missing-routee] not configured for routees of {expected_child_path}"),
  );
  assert!(slot.is_none(), "failed router creation must not reserve the child name");
}

#[test]
fn context_actor_of_accepts_non_balancing_routee_router_and_non_router_balancing_child() {
  let mut system = router_system();
  let parent = system.actor_of(parent_props(SupervisorStrategy::one_for_one(3)));
  let balancing_starts = Arc::new(AtomicUsize::new(0));
  let balancing_props = counting_props(&balancing_starts).with_dispatcher("balancing-dispatcher");
  let router_props =
    Props::empty().with_dispatcher("pinned-dispatcher").with_router(router_config(PoolKind::RoundRobin, None));

  let (router, balancing) = in_context(&mut system, &parent, move |context| {
    let router = context.actor_of(router_props.clone(), "router");
    let balancing = context.actor_of(balancing_props.clone(), "balancing");
    (router, balancing)
  });

  let router = router.expect("a router with pinned routees and default head must be accepted");
  let balancing = balancing.expect("a non-router child with a balancing dispatcher must be accepted");
  assert!(!system.is_actor_terminated(&router));
  assert!(!system.is_actor_terminated(&balancing));
  assert_eq!(balancing_starts.load(Ordering::SeqCst), 1);
}

type RouterCaseProps = fn(&Arc<AtomicUsize>) -> Props;

#[test]
fn anonymous_and_weak_child_entries_enforce_router_configuration_rules() {
  let cases: [(&str, RouterCaseProps); 3] = [
    ("with router dispatcher [balancing-dispatcher]", |starts| {
      counting_props(starts).with_router(router_config(PoolKind::RoundRobin, Some("balancing-dispatcher")))
    }),
    ("not configured for routees of", |starts| {
      counting_props(starts).with_dispatcher("missing-routee").with_router(router_config(PoolKind::RoundRobin, None))
    }),
    ("not configured for router of", |starts| {
      counting_props(starts).with_router(router_config(PoolKind::RoundRobin, Some("missing-head")))
    }),
  ];

  for (diagnostic, build_props) in cases {
    let mut system = router_system();
    let parent = system.actor_of(parent_props(SupervisorStrategy::default_strategy()));
    let rejected_starts = Arc::new(AtomicUsize::new(0));
    let invalid = build_props(&rejected_starts);
    let anon_rejected = in_context(&mut system, &parent, move |context| {
      catch_unwind(AssertUnwindSafe(|| {
        context.actor_of_with_strategy(invalid.clone(), SupervisorStrategy::default_strategy())
      }))
    });
    assert_panic(anon_rejected, diagnostic);
    assert_eq!(rejected_starts.load(Ordering::SeqCst), 0);

    let weak = system.downgrade();
    let weak_try_starts = Arc::new(AtomicUsize::new(0));
    let weak_try_rejected = weak.try_spawn_child(
      &parent,
      build_props(&weak_try_starts),
      Some("router"),
      SupervisorStrategy::default_strategy(),
    );
    assert_configuration(weak_try_rejected, diagnostic);
    assert_eq!(weak_try_starts.load(Ordering::SeqCst), 0);
    let weak_try_retry = weak
      .try_spawn_child(&parent, Props::empty(), Some("router"), SupervisorStrategy::default_strategy())
      .expect("same name must remain free after weak.try_spawn_child router rejection");
    system.stop(&weak_try_retry);
    system.run_until_idle();

    let weak_panic_starts = Arc::new(AtomicUsize::new(0));
    let weak_panic_invalid = build_props(&weak_panic_starts);
    let weak_panic_rejected = catch_unwind(AssertUnwindSafe(|| {
      weak.spawn_child(&parent, weak_panic_invalid, Some("router"), SupervisorStrategy::default_strategy())
    }));
    assert_panic(weak_panic_rejected, diagnostic);
    assert_eq!(weak_panic_starts.load(Ordering::SeqCst), 0);
    let weak_panic_retry =
      weak.spawn_child(&parent, Props::empty(), Some("router"), SupervisorStrategy::default_strategy());
    assert_eq!(weak_panic_retry.path().name(), "router");
  }
}

#[test]
fn context_actor_of_prioritizes_termination_and_name_errors_over_router_configuration() {
  let bad_router = Props::empty()
    .with_dispatcher("missing-routee")
    .with_router(router_config(PoolKind::RoundRobin, Some("balancing-dispatcher")));

  let mut system = router_system();
  let parent = system.actor_of(parent_props(SupervisorStrategy::one_for_one(3)));
  let bad_for_names = bad_router.clone();
  let (empty, invalid_syntax, duplicate, config) = in_context(&mut system, &parent, move |context| {
    context.actor_of(Props::empty(), "occupied").unwrap();
    let empty = context.actor_of(bad_for_names.clone(), "");
    let invalid_syntax = context.actor_of(bad_for_names.clone(), "$reserved");
    let duplicate = context.actor_of(bad_for_names.clone(), "occupied");
    let config = context.actor_of(bad_for_names.clone(), "free");
    (empty, invalid_syntax, duplicate, config)
  });

  assert_invalid_name(empty, InvalidActorNameError::empty_name());
  match invalid_syntax {
    | Err(error) => {
      assert!(error.is::<InvalidActorNameError>(), "expected InvalidActorNameError, got {error:?}");
      assert!(!error.is::<ActorSpawnError>(), "InvalidName must not match ActorSpawnError");
      assert!(!error.is::<ConfigurationError>(), "InvalidName must not match ConfigurationError");
      assert!(matches!(error, ActorCreationError::InvalidName(_)), "expected InvalidName, got {error:?}");
    },
    | other => panic!("expected InvalidName for syntax error, got {other:?}"),
  }
  assert_invalid_name(duplicate, InvalidActorNameError::name_taken("occupied"));
  assert_configuration(config, "missing-routee");

  let mut spec = FraktorSpec::with_dispatchers("RouterChildTerminationPrecedence", router_dispatcher_configs());
  let system = spec.system_mut();
  let (send, recv) = mpsc::channel();
  let bad_for_stop = bad_router;
  let strategy = SupervisorStrategy::one_for_one(3).with_child_terminated(move |context, _, _| {
    for name in ["", "late"] {
      send.send(context.actor_of(bad_for_stop.clone(), name)).unwrap();
    }
  });
  let parent = system.actor_of(parent_props(strategy));
  in_context(system, &parent, |context| context.actor_of(Props::empty(), "child")).unwrap();
  let weak = system.downgrade();
  let filter = EventFilter::of::<ActorSpawnError>().with_message("handleChildTerminated failed").with_occurrences(1);
  EventFilter::intercept(&filter, system, move || {
    weak.stop(&parent);
    weak.run_until_idle();
  });
  assert_invalid_name(recv.try_recv().unwrap(), InvalidActorNameError::empty_name());
  assert_spawn_refused(recv.try_recv().unwrap(), ActorSpawnError::Terminating);
}

#[test]
fn context_actor_of_valid_router_child_runs_router_head_and_reports_unhandled_message() {
  let mut system = router_system();
  let (send, recv) = mpsc::channel();
  let listener = system.actor_of(Props::new(move || UnhandledCollector(send.clone())));
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<UnhandledMessage>()));
  let parent = system.actor_of(parent_props(SupervisorStrategy::one_for_one(3)));

  let routee_starts = Arc::new(AtomicUsize::new(0));
  let routee_received = Arc::new(AtomicUsize::new(0));
  let starts_for_props = Arc::clone(&routee_starts);
  let received_for_props = Arc::clone(&routee_received);
  let router_props = Props::new(move || RouteeProbe {
    starts: Arc::clone(&starts_for_props),
    received: Arc::clone(&received_for_props),
  })
  .with_dispatcher("pinned-dispatcher")
  .with_router(router_config(PoolKind::ConsistentHashing { virtual_nodes_factor: 10 }, None));

  let router = in_context(&mut system, &parent, move |context| context.actor_of(router_props.clone(), "router"))
    .expect("valid child router must be created");
  let sender = system.dead_letters();
  router.tell(42_i32, sender.clone());
  system.run_until_idle();

  assert_eq!(routee_starts.load(Ordering::SeqCst), 5, "child consistent-hashing pool must start its 5 routees");
  assert_eq!(routee_received.load(Ordering::SeqCst), 0, "unmapped message must not be delivered to routees");

  let group_props = Props::empty()
    .with_group_router(GroupRouterConfig::new(GroupKind::ConsistentHashing { virtual_nodes_factor: 10 }, Vec::new()));
  let group = in_context(&mut system, &parent, move |context| context.actor_of(group_props.clone(), "group-router"))
    .expect("valid child group router must be created");
  group.tell(AdjustPoolSize::new(1), sender.clone());
  system.run_until_idle();

  let unhandled = recv.try_recv().expect("RouterHeadActor must report AdjustPoolSize on group as UnhandledMessage");
  assert_eq!(unhandled.message().downcast_ref::<AdjustPoolSize>(), Some(&AdjustPoolSize::new(1)));
  assert_eq!(unhandled.sender(), &sender);
  assert_eq!(unhandled.recipient(), &group);
}

#[test]
fn context_actor_of_rejects_broken_empty_router_head_aliases_without_reserving() {
  for (alias, mut settings) in broken_empty_router_alias_settings() {
    settings.define_dispatcher("routee", MailboxDefinition::bounded(7, 9));
    let setup = ActorSystemSetup::empty().with_setup(settings);
    let mut system = ActorSystem::with_setup("BrokenEmptyChildRouterHead", Arc::new(ChannelBoundary::new()), setup);
    let parent = system.actor_of(parent_props(SupervisorStrategy::one_for_one(3)));
    let rejected_starts = Arc::new(AtomicUsize::new(0));
    let invalid = counting_props(&rejected_starts)
      .with_dispatcher("routee")
      .with_router(router_config(PoolKind::RoundRobin, Some("")));
    let valid_retry = Props::empty().with_dispatcher("routee").with_router(router_config(PoolKind::RoundRobin, None));

    let (rejected, slot, retried) = in_context(&mut system, &parent, move |context| {
      let rejected = context.actor_of(invalid.clone(), "router");
      let slot = context.child("router");
      let retried = context.actor_of(valid_retry.clone(), "router");
      (rejected, slot, retried)
    });

    assert_configuration(rejected, "configuration problem while creating");
    assert!(slot.is_none(), "{alias}: broken empty head alias must not reserve the child name");
    assert!(retried.is_ok(), "{alias}: same-name retry with valid router must succeed");
    assert_eq!(rejected_starts.load(Ordering::SeqCst), 0);
  }
}

#[cfg(feature = "test-support")]
mod test_actor_creation {
  use fraktor_actor_kernel::kernel::actor::test_support::ActorHandle;

  use super::*;

  type TestActorRequest = (Props, ActorHandle);

  fn exercise_test_actor_entry(
    spawn: impl Fn(&mut ActorSystem, &ActorRef, Vec<TestActorRequest>) -> Vec<Result<ActorRef, ActorCreationError>>,
  ) {
    for (id, invalid, rejected_starts) in invalid_recipes(false) {
      let mut system = system();
      let parent = system.actor_of(parent_props(SupervisorStrategy::default_strategy()));
      system.run_until_idle();
      let rejected_handle = ActorHandle::new();
      let accepted_handle = ActorHandle::new();
      let accepted_starts = Arc::new(AtomicUsize::new(0));
      let requests = vec![
        (invalid.clone(), rejected_handle.clone()),
        (counting_props(&accepted_starts), accepted_handle.clone()),
        (invalid, ActorHandle::new()),
      ];
      let [rejected, accepted, duplicate] = spawn(&mut system, &parent, requests).try_into().unwrap();
      system.run_until_idle();

      assert_configuration(rejected, id);
      let accepted = accepted.expect("retry with valid Props must create the test actor");
      assert_invalid_name(duplicate, InvalidActorNameError::name_taken("candidate"));
      assert_eq!(rejected_handle.dispatcher_kind(), None);
      assert!(!rejected_handle.has_started());
      assert!(accepted_handle.has_started());
      assert_eq!(rejected_starts.load(Ordering::SeqCst), 0);
      assert_eq!(accepted_starts.load(Ordering::SeqCst), 1);
      system.stop(&accepted);
      system.run_until_idle();
      let retry = spawn(&mut system, &parent, vec![(Props::empty(), ActorHandle::new())]);
      assert!(retry[0].is_ok());
    }
  }

  #[test]
  fn weak_try_spawn_test_actor_checks_configuration() {
    exercise_test_actor_entry(|system, parent, requests| {
      let weak = system.downgrade();
      requests
        .into_iter()
        .map(|(props, handle)| weak.try_spawn_test_actor(Some(parent), props, Some("candidate"), handle))
        .collect()
    });
  }

  #[test]
  fn context_try_spawn_test_actor_checks_configuration() {
    exercise_test_actor_entry(|system, parent, requests| {
      in_context(system, parent, move |context| {
        let parent = context.self_ref();
        requests
          .iter()
          .map(|(props, handle)| {
            context.try_spawn_test_actor(Some(&parent), props.clone(), Some("candidate"), handle.clone())
          })
          .collect()
      })
    });
  }

  #[test]
  fn both_test_actor_entries_panic_for_an_unstarted_supervisor_before_checking_configuration() {
    let mut weak_system = system();
    let unstarted = weak_system.actor_of(Props::empty());
    let invalid = Props::empty().with_dispatcher(UNKNOWN_DISPATCHER);
    let rejected = catch_unwind(AssertUnwindSafe(|| {
      weak_system
        .downgrade()
        .try_spawn_test_actor(Some(&unstarted), invalid, Some("candidate"), ActorHandle::new())
        .unwrap()
    }));
    assert_panic(rejected, "cannot attach a TestActor to an unstarted top-level actor");

    let mut context_system = system();
    let parent = context_system.actor_of(parent_props(SupervisorStrategy::default_strategy()));
    let rejected = in_context(&mut context_system, &parent, |context| {
      let unstarted = context.actor_of(Props::empty(), "unstarted").unwrap();
      let invalid = Props::empty().with_dispatcher(UNKNOWN_DISPATCHER);
      catch_unwind(AssertUnwindSafe(|| {
        context.try_spawn_test_actor(Some(&unstarted), invalid, Some("candidate"), ActorHandle::new()).unwrap()
      }))
    });
    assert_panic(rejected, "cannot attach a TestActor to an unstarted top-level actor");
  }

  #[test]
  fn weak_try_spawn_test_actor_on_stopped_parent_and_terminated_system_is_refused() {
    let mut system = system();
    let parent = system.actor_of(Props::empty());
    system.run_until_idle();
    system.stop(&parent);
    system.run_until_idle();

    let weak = system.downgrade();
    for name in [Some("late"), None] {
      let result = weak.try_spawn_test_actor(Some(&parent), Props::empty(), name, ActorHandle::new());
      assert_spawn_refused(result, ActorSpawnError::Terminating);
    }

    system.terminate_and_run();
    for name in [Some("late"), None] {
      let result = weak.try_spawn_test_actor(None, Props::empty(), name, ActorHandle::new());
      assert_spawn_refused(result, ActorSpawnError::Terminating);
    }
  }
}

const ERROR_MAILBOX: &str = "error-mailbox";

#[derive(Debug, PartialEq)]
struct DeliberateFailure(&'static str);

const FAILURE: DeliberateFailure = DeliberateFailure("deliberate test failure");

/// The queue factory of `SupervisorSpec.Mailbox`, whose `create` throws.
struct ThrowingQueue;

impl MessageQueueFactory for ThrowingQueue {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    _: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    panic::panic_any(FAILURE)
  }
}

fn error_mailbox_system(name: &str) -> ActorSystem {
  mailbox_system(name, Arc::new(ThrowingQueue))
}

fn mailbox_system(name: &str, factory: Arc<dyn MessageQueueFactory>) -> ActorSystem {
  let mut settings = DispatchSettings::new();
  settings.set_mailbox_kind(ERROR_MAILBOX, MailboxKind::Custom(factory, MailboxSemantics::Unbounded));
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty().with_setup(settings))
}

fn assert_thrown_queue(result: Result<ActorRef, ActorCreationError>, expected: &str) {
  let error = match result {
    | Err(ActorCreationError::Configuration(error)) => error,
    | other => panic!("expected ConfigurationError for a throwing mailbox, got {other:?}"),
  };
  assert_eq!(error.to_string(), expected);
  assert_eq!(error.with_cause_ref::<DeliberateFailure, _>(|cause| *cause == FAILURE), Ok(Some(true)));
}

// SupervisorSpec "log pre-creation check failures" / "creating a normal child
// actor" (L518-527): ActorRefProvider.scala L711-725.
#[test]
fn child_whose_mailbox_throws_is_refused_with_the_thrown_value_as_cause() {
  let mut system = error_mailbox_system("ThrowingChildMailbox");
  let parent = system.actor_of_named(parent_props(SupervisorStrategy::default_strategy()), "middle").unwrap();
  let starts = Arc::new(AtomicUsize::new(0));
  let failing = counting_props(&starts).with_mailbox(ERROR_MAILBOX);
  let (refused, slot, retry) = in_context(&mut system, &parent, move |context| {
    let refused = context.actor_of(failing.clone(), "child");
    let slot = context.child("child");
    let retry = context.actor_of(Props::empty(), "child");
    (refused, slot, retry)
  });

  assert_thrown_queue(
    refused,
    "configuration problem while creating [fraktor://ThrowingChildMailbox/user/middle/child] with dispatcher [pekko.actor.default-dispatcher] and mailbox [error-mailbox]",
  );
  assert!(slot.is_none(), "a refused child stayed registered");
  assert!(retry.is_ok(), "the name stays free after the refusal: {retry:?}");
  assert_eq!(starts.load(Ordering::SeqCst), 0);
}

// SupervisorSpec "log pre-creation check failures" / "creating a router"
// (L535-544): ActorRefProvider.scala L745-762.
#[test]
fn child_router_whose_mailbox_throws_is_refused_with_the_thrown_value_as_cause() {
  let mut system = error_mailbox_system("ThrowingRouterMailbox");
  let parent = system.actor_of_named(parent_props(SupervisorStrategy::default_strategy()), "middle").unwrap();
  let starts = Arc::new(AtomicUsize::new(0));
  let router = RouterConfig::new(PoolKind::RoundRobin, 1);
  let failing = counting_props(&starts).with_mailbox(ERROR_MAILBOX).with_router(router);
  let refused = in_context(&mut system, &parent, move |context| context.actor_of(failing.clone(), "router"));

  assert_thrown_queue(
    refused,
    "configuration problem while creating [fraktor://ThrowingRouterMailbox/user/middle/router] with router dispatcher [pekko.actor.default-dispatcher] and mailbox [error-mailbox] and routee dispatcher [pekko.actor.default-dispatcher] and mailbox [error-mailbox]",
  );
  assert_eq!(starts.load(Ordering::SeqCst), 0);
}

// A top-level actor is attached (`attachChild`, `async = true`): the handle
// returns, and the queue that throws when the user guardian starts the actor
// fails its initialization, so the guardian logs one ActorInitializationException
// and stops it (RepointableActorRef.scala L112-121, Dispatch.scala L117-125).
fn collect_errors(system: &mut ActorSystem) -> Arc<sync::Mutex<Vec<ErrorEvent>>> {
  let errors = Arc::new(sync::Mutex::new(Vec::<ErrorEvent>::new()));
  let collector = system.function_ref("errors", {
    let errors = Arc::clone(&errors);
    move |_: Option<&ActorRef>, message: Message| {
      if let Some(event) = message.downcast_ref::<ErrorEvent>() {
        errors.lock().unwrap().push(event.clone());
      }
    }
  });
  assert!(system.event_stream().subscribe(Some(collector), EventClass::of::<ErrorEvent>()));
  errors
}

fn assert_failed_initialization(system: &mut ActorSystem, attached: &ActorRef, starts: &AtomicUsize) {
  let errors = collect_errors(system);
  assert!(!system.is_actor_terminated(attached), "the attached actor waits for the guardian's turn");

  system.run_until_idle();

  let errors = errors.lock().unwrap();
  assert_eq!(errors.len(), 1, "one failure is logged");
  assert_eq!(errors[0].cause_name(), Some("ActorInitializationException"));
  assert_eq!(errors[0].log_source(), attached.path().to_string());
  // `initWithFailure` wraps what the queue threw without its message
  // (dungeon/Dispatch.scala L117-125).
  let wrapper = format!("{}: failure while creating ActorCell", attached.path());
  assert_eq!(errors[0].cause_message(), Some(wrapper.as_str()));
  assert_eq!(errors[0].with_cause_ref::<DeliberateFailure, _>(|cause| *cause == FAILURE), Ok(Some(true)));
  assert!(system.is_actor_terminated(attached), "the guardian stops the actor that failed to start");
  assert_eq!(starts.load(Ordering::SeqCst), 0);
}

fn catching_error_mailbox_system(name: &str) -> ActorSystem {
  let mut settings = DispatchSettings::new();
  settings.set_mailbox_kind(ERROR_MAILBOX, MailboxKind::Custom(Arc::new(ThrowingQueue), MailboxSemantics::Unbounded));
  ActorSystem::with_setup_and_failure_catcher(
    name,
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings),
    Arc::new(UnwindCatcher),
  )
}

// SupervisorSpec "log pre-creation check failures" / "creating a top-level
// actor" (L512-516).
#[test]
fn top_level_actor_whose_mailbox_throws_fails_its_initialization() {
  let mut system = catching_error_mailbox_system("ThrowingTopLevelMailbox");
  let starts = Arc::new(AtomicUsize::new(0));
  let attached = system.try_actor_of(counting_props(&starts).with_mailbox(ERROR_MAILBOX), Some("top"));
  let attached = attached.expect("the handle returns before the guardian starts the actor");

  assert_failed_initialization(&mut system, &attached, &starts);
}

// SupervisorSpec "log pre-creation check failures" / "creating a top-level
// router" (L529-533): the head's queue throws, so no routee is created.
#[test]
fn top_level_router_whose_mailbox_throws_fails_its_initialization() {
  let mut system = catching_error_mailbox_system("ThrowingTopLevelRouterMailbox");
  let starts = Arc::new(AtomicUsize::new(0));
  let router = RouterConfig::new(PoolKind::RoundRobin, 1);
  let attached = system.try_actor_of(counting_props(&starts).with_mailbox(ERROR_MAILBOX).with_router(router), None);
  let attached = attached.expect("the handle returns before the guardian starts the router");

  assert_failed_initialization(&mut system, &attached, &starts);
}

// `systemActorOf` attaches the child to the system guardian with
// `attachChild` (`async = true`, ActorSystem.scala L941-942), so the handle
// returns, and a queue that throws fails the child's initialization in the
// guardian's turn (RepointableActorRef.scala L112-121).
#[test]
fn system_actor_whose_mailbox_throws_fails_its_initialization() {
  let mut system = catching_error_mailbox_system("ThrowingSystemActorMailbox");
  let starts = Arc::new(AtomicUsize::new(0));
  let attached = system.system_actor_of(counting_props(&starts).with_mailbox(ERROR_MAILBOX), "service");
  let attached = attached.expect("the handle returns before the system guardian starts the actor");

  assert_failed_initialization(&mut system, &attached, &starts);
}

// A weak handle that names a guardian as the parent attaches the child as
// `attachChild` does, for `/user` and for `/system` alike.
#[test]
fn weak_handle_child_of_a_guardian_whose_mailbox_throws_fails_its_initialization() {
  for guardian in ["user", "system"] {
    let mut system = catching_error_mailbox_system("ThrowingWeakGuardianChildMailbox");
    let parent = if guardian == "user" { system.guardian() } else { system.system_guardian() };
    let starts = Arc::new(AtomicUsize::new(0));
    let attached = system.downgrade().try_spawn_child(
      &parent,
      counting_props(&starts).with_mailbox(ERROR_MAILBOX),
      Some("child"),
      SupervisorStrategy::default_strategy(),
    );
    let attached = attached.expect("the handle returns before the guardian starts the actor");

    assert_failed_initialization(&mut system, &attached, &starts);
  }
}

// The child of `systemActorOf` starts when the system guardian takes its
// `Supervise`, which logs `now supervising` there (ActorCell.scala L730-733,
// `handleSupervise`), not before the handle returns.
#[test]
fn system_actor_is_supervised_in_the_system_guardians_turn() {
  let setup = ActorSystemSetup::empty().with_setup(DebugSettings::defaults().with_lifecycle(true));
  let mut system = ActorSystem::with_setup("SystemActorSupervisedInTurn", Arc::new(ChannelBoundary::new()), setup);
  let supervising = Arc::new(Mutex::new(Vec::new()));
  let listener = system.function_ref("supervising", {
    let supervising = Arc::clone(&supervising);
    move |_: Option<&ActorRef>, message: Message| {
      if let Some(event) = message.downcast_ref::<Debug>() {
        if event.message().is_some_and(|text| text.starts_with("now supervising")) {
          supervising.lock().unwrap().push(event.message().expect("the event carries a message").to_string());
        }
      }
    }
  });
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Debug>()));
  system.run_until_idle();
  supervising.lock().unwrap().clear();
  let starts = Arc::new(AtomicUsize::new(0));

  let attached = system.system_actor_of(counting_props(&starts), "service").expect("the handle returns");

  assert!(supervising.lock().unwrap().is_empty(), "the system guardian has not taken the Supervise yet");
  system.run_until_idle();
  assert_eq!(*supervising.lock().unwrap(), vec![format!("now supervising {attached}")]);
  assert_eq!(starts.load(Ordering::SeqCst), 1);
}

// A pool `systemActorOf` attaches creates its routees in the system
// guardian's turn, so a routee whose queue throws fails the system guardian,
// whose root supervisor stops it and the system (ActorRefProvider.scala
// L525-529).
#[test]
fn system_pool_whose_routee_mailbox_throws_fails_the_system_guardian() {
  let mut system = mailbox_system("ThrowingSystemRouteeMailbox", Arc::new(ThrowsAfter(AtomicUsize::new(1))));
  let router = RouterConfig::new(PoolKind::RoundRobin, 1);
  let starts = Arc::new(AtomicUsize::new(0));
  let props = counting_props(&starts).with_mailbox(ERROR_MAILBOX).with_router(router);
  let errors = collect_errors(&mut system);

  let head = system.system_actor_of(props, "pool").expect("the handle returns before the routees are created");
  assert!(!system.is_terminated(), "nothing fails before the system guardian's turn");
  system.run_until_idle();

  let errors = errors.lock().unwrap();
  let first = errors.first().expect("the guardian's failure is logged");
  assert_eq!(first.cause_name(), Some("ConfigurationException"));
  assert_eq!(first.message(), Some("guardian failed, shutting down system"));
  assert!(system.is_actor_terminated(&head), "the head never starts");
  assert!(system.is_terminated(), "the failed system guardian shuts the system down");
  assert_eq!(starts.load(Ordering::SeqCst), 0);
}

// A system that terminates before the system guardian takes a child's
// `Supervise` releases the unstarted child and ends: the guardian never waits
// for a child that never started.
#[test]
fn terminating_before_the_system_guardians_turn_releases_the_unstarted_child() {
  let mut system = catching_error_mailbox_system("TerminateBeforeSystemTurn");
  let starts = Arc::new(AtomicUsize::new(0));
  let attached = system.system_actor_of(counting_props(&starts), "service").expect("the handle returns");

  system.terminate();
  system.run_until_idle();

  assert!(system.is_terminated(), "the system ends");
  assert!(system.is_actor_terminated(&attached));
}

// A router head whose queue threw is a plain cell in Pekko (`initWithFailure`),
// so a restart its guardian asks for fails again in the `RouterActor`
// constructor (RoutedActorCell.scala L158-162) instead of running a head
// without routees. The guardian restarts it until its limit and then stops it.
#[test]
fn restarting_a_top_level_router_whose_mailbox_threw_fails_its_initialization_again() {
  for pool in [PoolKind::RoundRobin, PoolKind::Balancing] {
    let mut settings = DispatchSettings::new();
    settings.set_mailbox_kind(ERROR_MAILBOX, MailboxKind::Custom(Arc::new(ThrowingQueue), MailboxSemantics::Unbounded));
    let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(GuardianSupervisorStrategy::new(|| {
      SupervisorStrategy::one_for_one_restarting_initialization_failures(2)
    }));
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      "RestartedThrowingRouterMailbox",
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    let errors = collect_errors(&mut system);
    let starts = Arc::new(AtomicUsize::new(0));
    let router = RouterConfig::new(pool.clone(), 1);
    let head = system
      .try_actor_of(counting_props(&starts).with_mailbox(ERROR_MAILBOX).with_router(router), Some("router"))
      .expect("the handle returns before the guardian starts the router");

    system.run_until_idle();

    let failures =
      errors.lock().unwrap().iter().filter(|event| event.cause_name() == Some("ActorInitializationException")).count();
    assert!(failures >= 2, "{pool:?}: every restart fails the head's initialization again: {failures}");
    assert!(system.is_actor_terminated(&head), "{pool:?}: the guardian stops the head once its restarts are spent");
    assert_eq!(starts.load(Ordering::SeqCst), 0, "{pool:?}: no routee starts");
  }
}

#[test]
fn weak_handle_child_whose_mailbox_throws_is_refused_with_the_thrown_value_as_cause() {
  let mut system = error_mailbox_system("ThrowingWeakChildMailbox");
  let parent = system.actor_of_named(parent_props(SupervisorStrategy::default_strategy()), "middle").unwrap();
  system.run_until_idle();
  let starts = Arc::new(AtomicUsize::new(0));
  let refused = system.downgrade().try_spawn_child(
    &parent,
    counting_props(&starts).with_mailbox(ERROR_MAILBOX),
    Some("child"),
    SupervisorStrategy::default_strategy(),
  );

  assert_thrown_queue(
    refused,
    "configuration problem while creating [fraktor://ThrowingWeakChildMailbox/user/middle/child] with dispatcher [pekko.actor.default-dispatcher] and mailbox [error-mailbox]",
  );
  assert_eq!(starts.load(Ordering::SeqCst), 0);
}

// A weak handle can name a router head as the parent of an ordinary child,
// which is refused with the thrown value as its cause like any other
// (ActorRefProvider.scala L711-725).
#[test]
fn weak_handle_child_of_a_router_head_whose_mailbox_throws_is_refused_with_the_thrown_value_as_cause() {
  let mut system = error_mailbox_system("ThrowingWeakChildOfRouterHeadMailbox");
  let router = RouterConfig::new(PoolKind::RoundRobin, 1);
  let head =
    system.actor_of_named(parent_props(SupervisorStrategy::default_strategy()).with_router(router), "router").unwrap();
  system.run_until_idle();
  let starts = Arc::new(AtomicUsize::new(0));
  let refused = system.downgrade().try_spawn_child(
    &head,
    counting_props(&starts).with_mailbox(ERROR_MAILBOX),
    None,
    SupervisorStrategy::default_strategy(),
  );

  let error = match refused {
    | Err(ActorCreationError::Configuration(error)) => error,
    | other => panic!("expected ConfigurationError for a throwing mailbox, got {other:?}"),
  };
  assert!(
    error.to_string().starts_with(
      "configuration problem while creating [fraktor://ThrowingWeakChildOfRouterHeadMailbox/user/router/$"
    ),
    "unexpected message: {error}"
  );
  assert_eq!(error.with_cause_ref::<DeliberateFailure, _>(|cause| *cause == FAILURE), Ok(Some(true)));
  assert_eq!(starts.load(Ordering::SeqCst), 0);
}

/// A queue factory that makes `queues` queues and throws on the next one.
struct ThrowsAfter(AtomicUsize);

impl MessageQueueFactory for ThrowsAfter {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    if self.0.fetch_sub(1, Ordering::SeqCst) == 0 {
      panic::panic_any(FAILURE);
    }
    Arc::new(UnboundedQueue::new(locks))
  }
}

// A routee is created by the head's `context.actorOf`, whose refusal fails
// the router's creation with a ConfigurationError naming the router's and
// the routees' configuration (ActorRefProvider.scala L745-762). Nothing stays
// registered, so the name is free again.
fn assert_refused_routee_queue(result: Result<ActorRef, ActorCreationError>, head: &str) {
  let error = match result {
    | Err(ActorCreationError::Configuration(error)) => error,
    | other => panic!("expected ConfigurationError for a throwing routee mailbox, got {other:?}"),
  };
  assert_eq!(
    error.to_string(),
    format!(
      "configuration problem while creating [{head}] with router dispatcher [pekko.actor.default-dispatcher] and mailbox [error-mailbox] and routee dispatcher [pekko.actor.default-dispatcher] and mailbox [error-mailbox]"
    )
  );
  let routee = error
    .source()
    .and_then(|source| source.downcast_ref::<ConfigurationError>())
    .expect("the routee's refusal is the cause");
  let prefix = format!("configuration problem while creating [{head}/$");
  assert!(routee.to_string().starts_with(&prefix), "unexpected routee message: {routee}");
  assert!(routee
    .to_string()
    .ends_with("] with dispatcher [pekko.actor.default-dispatcher] and mailbox [error-mailbox]"));
  assert_eq!(routee.with_cause_ref::<DeliberateFailure, _>(|cause| *cause == FAILURE), Ok(Some(true)));
}

// A top-level pool is attached: the handle returns, and the routees are
// created when the user guardian starts the head. Pekko's
// `RoutedActorCell.start` runs inside `point` but outside its
// `catchFailures` (RepointableActorRef.scala L112-131), so a routee whose
// queue throws fails the guardian's `systemInvoke`, and the root guardian
// stops it and the system (ActorRefProvider.scala L525-529).
#[test]
fn top_level_pool_whose_routee_mailbox_throws_fails_the_user_guardian() {
  let mut system = mailbox_system("ThrowingRouteeMailbox", Arc::new(ThrowsAfter(AtomicUsize::new(1))));
  let router = RouterConfig::new(PoolKind::RoundRobin, 1);
  let starts = Arc::new(AtomicUsize::new(0));
  let props = counting_props(&starts).with_mailbox(ERROR_MAILBOX).with_router(router);
  let errors = collect_errors(&mut system);

  let head = system.try_actor_of(props, Some("pool")).expect("the handle returns before the routees are created");
  assert!(!system.is_terminated(), "nothing fails before the guardian's turn");
  system.run_until_idle();

  let errors = errors.lock().unwrap();
  let first = errors.first().expect("the guardian's failure is logged");
  assert_eq!(first.cause_name(), Some("ConfigurationException"));
  assert_eq!(first.log_source(), "LocalActorRefProvider");
  assert_eq!(first.message(), Some("guardian failed, shutting down system"));
  let refusal = first
    .with_cause_ref::<ConfigurationError, _>(|error| error.to_string())
    .expect("the cause is readable")
    .expect("the cause is the refusal of the routee");
  // Nothing wraps what `cell.start()` throws, so the refusal is the routee's own.
  assert!(
    refusal.starts_with("configuration problem while creating [fraktor://ThrowingRouteeMailbox/user/pool/$"),
    "{refusal}"
  );
  assert!(system.is_actor_terminated(&head), "the head never starts");
  assert!(system.is_terminated(), "the failed guardian shuts the system down");
  assert_eq!(starts.load(Ordering::SeqCst), 0);
}

#[test]
fn child_pool_whose_routee_mailbox_throws_is_refused_to_its_parent() {
  let mut system = mailbox_system("ThrowingChildRouteeMailbox", Arc::new(ThrowsAfter(AtomicUsize::new(1))));
  let parent = system.actor_of_named(parent_props(SupervisorStrategy::default_strategy()), "middle").unwrap();
  let router = RouterConfig::new(PoolKind::RoundRobin, 1);
  let starts = Arc::new(AtomicUsize::new(0));
  let props = counting_props(&starts).with_mailbox(ERROR_MAILBOX).with_router(router);
  let (refused, slot, retry) = in_context(&mut system, &parent, move |context| {
    let refused = context.actor_of(props.clone(), "pool");
    let slot = context.child("pool");
    let retry = context.actor_of(props.clone(), "pool");
    (refused, slot, retry)
  });

  assert_refused_routee_queue(refused, "fraktor://ThrowingChildRouteeMailbox/user/middle/pool");
  assert!(slot.is_none(), "the refused pool left a child registered");
  assert!(retry.is_ok(), "the refused pool left its name taken");
}

/// Counts the queues it builds, each a plain queue without bound.
struct CountingQueue(Arc<AtomicUsize>);

impl MessageQueueFactory for CountingQueue {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Arc::new(UnboundedQueue::new(locks))
  }
}

/// Records the numbers it receives, in order.
struct Recording(Arc<Mutex<Vec<u32>>>);

impl Actor for Recording {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(number) = message.downcast_ref::<u32>() {
      self.0.lock().unwrap().push(*number);
    };
    Ok(())
  }
}

fn recording_props(received: &Arc<Mutex<Vec<u32>>>) -> Props {
  let received = Arc::clone(received);
  Props::new(move || Recording(Arc::clone(&received)))
}

// Pekko builds the queue of an attached actor in `newCell`, when the guardian
// takes the `Supervise` (RepointableActorRef.scala L112-121), so the factory
// is not called before the handle returns.
#[test]
fn attached_actor_builds_its_queue_in_the_guardians_turn() {
  for below in ["user", "system"] {
    let built = Arc::new(AtomicUsize::new(0));
    let mut system = mailbox_system("QueueInGuardianTurn", Arc::new(CountingQueue(Arc::clone(&built))));
    let received = Arc::new(Mutex::new(Vec::new()));
    let props = recording_props(&received).with_mailbox(ERROR_MAILBOX);
    let attached = if below == "user" {
      system.try_actor_of(props, Some("top")).unwrap()
    } else {
      system.system_actor_of(props, "top").unwrap()
    };
    attached.tell(1_u32, system.dead_letters());
    attached.tell(2_u32, system.dead_letters());
    assert_eq!(built.load(Ordering::SeqCst), 0, "{below}: the queue waits for the guardian's turn");

    system.run_until_idle();

    assert_eq!(built.load(Ordering::SeqCst), 1, "{below}");
    assert_eq!(*received.lock().unwrap(), vec![1, 2], "{below}: what was kept arrives in order");
  }
}

// An actor attached after `terminate` has already queued `Terminate` on `/user`
// never builds its queue (Pekko `ActorRefProvider.scala:565-591`,
// `dungeon/Children.scala:313-314`).
#[test]
fn attached_actor_of_a_system_that_ends_first_never_builds_its_queue() {
  let built = Arc::new(AtomicUsize::new(0));
  let mut system = mailbox_system("QueueNeverBuilt", Arc::new(CountingQueue(Arc::clone(&built))));
  let received = Arc::new(Mutex::new(Vec::new()));
  system.terminate();
  system.try_actor_of(recording_props(&received).with_mailbox(ERROR_MAILBOX), Some("top")).unwrap();

  system.run_until_idle();

  assert!(system.is_terminated());
  assert_eq!(built.load(Ordering::SeqCst), 0);
}

/// Builds a queue that serves odd numbers before even ones.
struct OddFirstQueue;

impl MessageQueueFactory for OddFirstQueue {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(PriorityQueue::new(
      |message: &Message| {
        MessagePriority::new(if message.downcast_ref::<u32>().is_some_and(|number| number % 2 == 1) { 0 } else { 1 })
      },
      true,
      locks,
    ))
  }
}

// `UnstartedCell.replaceWith` sends what it kept to the real cell
// (RepointableActorRef.scala L211-238), so the real queue orders it.
#[test]
fn kept_messages_are_ordered_by_the_queue_the_guardian_builds() {
  let mut system = mailbox_system("KeptMessagesReordered", Arc::new(OddFirstQueue));
  let received = Arc::new(Mutex::new(Vec::new()));
  let attached = system.try_actor_of(recording_props(&received).with_mailbox(ERROR_MAILBOX), Some("top")).unwrap();
  for number in [2_u32, 4, 1, 3] {
    attached.tell(number, system.dead_letters());
  }

  system.run_until_idle();

  assert_eq!(*received.lock().unwrap(), vec![1, 3, 2, 4]);
}

/// Builds a bounded queue with room for one envelope.
struct RoomForOne;

impl MessageQueueFactory for RoomForOne {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(BoundedQueue::new(1, locks))
  }
}

// What the real queue has no room for goes to dead letters, as
// `replaceWith`'s `sendMessage` to a full bounded mailbox does.
#[test]
fn kept_messages_the_built_queue_has_no_room_for_go_to_dead_letters() {
  let mut system = mailbox_system("KeptMessagesOverflow", Arc::new(RoomForOne));
  let letters = Arc::new(Mutex::new(Vec::new()));
  let listener = system.function_ref("letters", {
    let letters = Arc::clone(&letters);
    move |_: Option<&ActorRef>, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        if let Some(number) = letter.message().downcast_ref::<u32>() {
          letters.lock().unwrap().push(*number);
        }
      }
    }
  });
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
  let received = Arc::new(Mutex::new(Vec::new()));
  let attached = system.try_actor_of(recording_props(&received).with_mailbox(ERROR_MAILBOX), Some("top")).unwrap();
  for number in [1_u32, 2, 3] {
    attached.tell(number, system.dead_letters());
  }

  system.run_until_idle();

  assert_eq!(*received.lock().unwrap(), vec![1]);
  assert_eq!(*letters.lock().unwrap(), vec![2, 3]);
}

// A group head whose queue threw is a plain cell in Pekko (`initWithFailure`),
// which routes nothing: what is sent to it dies with the head instead of
// reaching the group's routees.
#[test]
fn group_head_whose_queue_throws_routes_nothing() {
  let mut system = catching_error_mailbox_system("ThrowingGroupHeadMailbox");
  let received = Arc::new(Mutex::new(Vec::new()));
  let routee = system.actor_of_named(recording_props(&received), "routee").unwrap();
  system.run_until_idle();
  let group = GroupRouterConfig::new(GroupKind::RoundRobin, vec![routee.path().to_string_without_address()]);
  let head = system.try_actor_of(Props::empty().with_mailbox(ERROR_MAILBOX).with_group_router(group), Some("group"));
  let head = head.expect("the handle returns before the guardian builds the head's queue");

  // Step the system one task at a time and send after each step, so a send
  // lands between the guardian's turn and the head's failed `Create`.
  for number in 1_u32..=20 {
    let _delivered = system.run_one();
    head.tell(number, system.dead_letters());
  }
  system.run_until_idle();

  assert!(system.is_actor_terminated(&head), "the head fails its initialization and stops");
  assert!(received.lock().unwrap().is_empty(), "nothing reaches the group's routee");
}

// The system's own bounded mailbox waits unstarted too: `UnstartedCell` keeps
// what is sent before the guardian's turn, and what the built queue has no room
// for goes to dead letters in that turn, not when it was sent.
#[test]
fn attached_actor_with_a_full_bounded_mailbox_refuses_in_the_guardians_turn() {
  let mut settings = DispatchSettings::new();
  settings.define_mailbox("bounded-one", MailboxDefinition::bounded(1, 1).with_push_timeout(PushTimeout::ZERO));
  settings.set_mailbox_kind("bounded-one", MailboxKind::Bounded);
  let mut system = ActorSystem::with_setup(
    "BoundedInGuardianTurn",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings),
  );
  let letters = Arc::new(Mutex::new(Vec::new()));
  let listener = system.function_ref("letters", {
    let letters = Arc::clone(&letters);
    move |_: Option<&ActorRef>, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        if let Some(number) = letter.message().downcast_ref::<u32>() {
          letters.lock().unwrap().push(*number);
        }
      }
    }
  });
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
  system.run_until_idle();
  let received = Arc::new(Mutex::new(Vec::new()));
  let attached = system.try_actor_of(recording_props(&received).with_mailbox("bounded-one"), Some("top")).unwrap();
  attached.tell(1_u32, system.dead_letters());
  attached.tell(2_u32, system.dead_letters());
  assert!(letters.lock().unwrap().is_empty(), "both are kept until the guardian's turn");

  system.run_until_idle();

  assert_eq!(*received.lock().unwrap(), vec![1]);
  assert_eq!(*letters.lock().unwrap(), vec![2]);
}

// A dead letter's subscriber runs while the guardian moves what was kept; a
// send of its to the same actor goes on after the move, as a send to Pekko's
// `UnstartedCell` waits for `replaceWith` (RepointableActorRef.scala L211-238).
#[test]
fn a_send_from_a_dead_letter_subscriber_during_the_move_goes_on_after_it() {
  let mut settings = DispatchSettings::new();
  settings.define_mailbox("bounded-one", MailboxDefinition::bounded(1, 1).with_push_timeout(PushTimeout::ZERO));
  settings.set_mailbox_kind("bounded-one", MailboxKind::Bounded);
  let mut system = ActorSystem::with_setup(
    "SendFromDeadLetterDuringMove",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings),
  );
  let target: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));
  let letters = Arc::new(Mutex::new(Vec::new()));
  let listener = system.function_ref("letters", {
    let letters = Arc::clone(&letters);
    let target = Arc::clone(&target);
    move |_: Option<&ActorRef>, message: Message| {
      let Some(number) =
        message.downcast_ref::<DeadLetter>().and_then(|letter| letter.message().downcast_ref::<u32>().copied())
      else {
        return;
      };
      letters.lock().unwrap().push(number);
      if number == 2 {
        if let Some(target) = target.lock().unwrap().as_ref() {
          target.tell(3_u32, target.clone());
        }
      }
    }
  });
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
  system.run_until_idle();
  let received = Arc::new(Mutex::new(Vec::new()));
  let attached = system.try_actor_of(recording_props(&received).with_mailbox("bounded-one"), Some("top")).unwrap();
  *target.lock().unwrap() = Some(attached.clone());
  attached.tell(1_u32, system.dead_letters());
  attached.tell(2_u32, system.dead_letters());

  system.run_until_idle();

  assert_eq!(*received.lock().unwrap(), vec![1]);
  assert_eq!(*letters.lock().unwrap(), vec![2, 3], "3 finds the queue full once the move has ended");
}

/// Builds a queue whose ordering sends `2` to the actor the first time it
/// orders `1`.
struct SendingWhileOrdering(Arc<Mutex<Option<ActorRef>>>);

impl MessageQueueFactory for SendingWhileOrdering {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let target = Arc::clone(&self.0);
    Arc::new(PriorityQueue::new(
      move |message: &Message| {
        if message.downcast_ref::<u32>() == Some(&1) {
          if let Some(target) = target.lock().unwrap().take() {
            target.tell(2_u32, target.clone());
          }
        }
        MessagePriority::new(0)
      },
      true,
      locks,
    ))
  }
}

// The real queue classifies what was kept outside the gate; a send it makes
// to the same actor goes behind what was kept instead of holding the move up.
#[test]
fn a_send_from_the_built_queues_ordering_during_the_move_goes_behind_what_was_kept() {
  let target = Arc::new(Mutex::new(None));
  let mut system = mailbox_system("SendFromOrderingDuringMove", Arc::new(SendingWhileOrdering(Arc::clone(&target))));
  let received = Arc::new(Mutex::new(Vec::new()));
  let attached = system.try_actor_of(recording_props(&received).with_mailbox(ERROR_MAILBOX), Some("top")).unwrap();
  *target.lock().unwrap() = Some(attached.clone());
  attached.tell(1_u32, system.dead_letters());
  attached.tell(3_u32, system.dead_letters());

  system.run_until_idle();

  assert_eq!(*received.lock().unwrap(), vec![1, 3, 2]);
}

struct ControlAwareActor;

impl Actor for ControlAwareActor {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::ControlAware)
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct NoOpCustomRouter;

impl CustomRouterConfig for NoOpCustomRouter {
  fn create_router(&self) -> Result<Router, ActorError> {
    Ok(Router::new(Arc::new(RoundRobinRoutingLogic::new()), Vec::new()))
  }
}

fn refusal_router_system(custom_paths: &[&str]) -> ActorSystem {
  let dispatchers = Dispatchers::new(vec![DispatcherConfig { id: "bal".to_string(), kind: DispatcherKind::Balancing }]);
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher("dangling", "not-defined");
  settings.define_mailbox("plain-unbounded", MailboxDefinition::new(None, None));
  let registry = CustomRouterRegistry::new()
    .with_router("custom.NoOp", |_| Ok(Arc::new(NoOpCustomRouter) as Arc<dyn CustomRouterConfig>));
  let sections = custom_paths.iter().map(|path| {
    (
      (*path).to_string(),
      DeploymentSection { router: RouterSelection::from_setting("custom.NoOp").into(), ..DeploymentSection::empty() },
    )
  });
  let deployer = Deployer::from_sections_with_routers(sections, &registry).expect("valid custom router deployer");
  let setup = ActorSystemSetup::empty().with_setup(dispatchers).with_setup(settings).with_setup(deployer);
  ActorSystem::with_setup("RouterRefusals", Arc::new(ChannelBoundary::new()), setup)
}

fn assert_router_refusal(
  result: Result<ActorRef, ActorCreationError>,
  expected_path: &str,
  expected_head_dispatcher: &str,
  expected_routee_dispatcher: &str,
  expected_mailbox: &str,
  check_source: impl FnOnce(&str, &str),
) {
  let error = match result {
    | Err(ActorCreationError::Configuration(error)) => error,
    | other => panic!(
      "expected ConfigurationError for path={expected_path} head={expected_head_dispatcher} routee={expected_routee_dispatcher} mailbox={expected_mailbox}, got {other:?}"
    ),
  };
  let expected_outer = format!(
    "configuration problem while creating [{expected_path}] with router dispatcher [{expected_head_dispatcher}] and mailbox [{expected_mailbox}] and routee dispatcher [{expected_routee_dispatcher}] and mailbox [{expected_mailbox}]"
  );
  assert_eq!(error.to_string(), expected_outer);
  let source = error.source().expect("router refusal must carry its inner cause").to_string();
  check_source(expected_path, &source);
}

fn check_router_refusal_entries(
  system: &mut ActorSystem,
  parent: &ActorRef,
  build: impl Fn() -> Props,
  head_disp: &str,
  routee_disp: &str,
  mailbox: &str,
  check_source: impl Fn(&str, &str),
) {
  let top_path = "fraktor://RouterRefusals/user/router";
  let child_path = "fraktor://RouterRefusals/user/parent/router";
  let outside_path = "fraktor://RouterRefusals/user/parent/outside";
  let weak = system.downgrade();

  assert_router_refusal(
    system.actor_of_named(build(), "router"),
    top_path,
    head_disp,
    routee_disp,
    mailbox,
    &check_source,
  );
  let props = build();
  let in_ctx = in_context(system, parent, move |ctx| ctx.actor_of(props.clone(), "router"));
  assert_router_refusal(in_ctx, child_path, head_disp, routee_disp, mailbox, &check_source);
  let outside = weak.try_spawn_child(parent, build(), Some("outside"), SupervisorStrategy::default_strategy());
  assert_router_refusal(outside, outside_path, head_disp, routee_disp, mailbox, &check_source);
}

// Covers Pekko `ActorRefProvider.scala:728-762` and `RoutedActorRef.scala:48-53` (#2599):
// every router refusal inside the `try` carries the router-specific outer text and the
// inner cause, checking mailboxes before rejecting a `BalancingDispatcher` head.
#[test]
fn router_configuration_refusals_use_router_text_and_pekko_order() {
  let default_disp = DEFAULT_DISPATCHER_ID;
  let default_mb = "pekko.actor.default-mailbox";

  // Pool, group, and custom routers with undefined mailbox, dangling routee alias, and queue mismatch.
  let custom_paths = ["/router", "/parent/router", "/parent/outside"];
  type AttachRouter = fn(Props) -> Props;
  let kinds: [(&str, &[&str], AttachRouter); 3] = [
    ("pool", &[], |p| p.with_router(RouterConfig::new(PoolKind::RoundRobin, 1))),
    ("group", &[], |p| p.with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, vec!["/user/w".into()]))),
    ("custom", &custom_paths, |p| p.with_from_config(FromConfig::default())),
  ];

  for (label, deploy_paths, attach) in &kinds {
    let mut system = refusal_router_system(deploy_paths);
    let parent = system.actor_of_named(parent_props(SupervisorStrategy::default_strategy()), "parent").unwrap();
    system.run_until_idle();

    check_router_refusal_entries(
      &mut system,
      &parent,
      || attach(Props::empty().with_mailbox("missing")),
      default_disp,
      default_disp,
      "missing",
      |_, source| assert_eq!(source, "Mailbox Type [missing] not configured", "{label}: missing mailbox"),
    );
    check_router_refusal_entries(
      &mut system,
      &parent,
      || attach(Props::empty().with_dispatcher("dangling")),
      default_disp,
      "dangling",
      default_mb,
      |_, source| assert!(source.contains("not-defined"), "{label}: dangling routee alias: {source}"),
    );
    check_router_refusal_entries(
      &mut system,
      &parent,
      || attach(Props::new(|| ControlAwareActor).with_mailbox("plain-unbounded")),
      default_disp,
      default_disp,
      "plain-unbounded",
      |_, source| assert!(source.contains("does not fulfill requirement"), "{label}: requirement mismatch: {source}"),
    );
  }

  // Pool and group routers with dangling router dispatcher, balancing router dispatcher,
  // and balancing router dispatcher + undefined mailbox (mailbox checked first).
  let mut system = refusal_router_system(&[]);
  let parent = system.actor_of_named(parent_props(SupervisorStrategy::default_strategy()), "parent").unwrap();
  system.run_until_idle();
  type BuildHeadRouter = fn(&str) -> Props;
  let head_kinds: [(&str, BuildHeadRouter); 2] = [
    ("pool", |d| Props::empty().with_router(RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher(d))),
    ("group", |d| {
      Props::empty().with_group_router(
        GroupRouterConfig::new(GroupKind::RoundRobin, vec!["/user/w".into()]).with_router_dispatcher(d),
      )
    }),
  ];

  for (label, build_with_head) in &head_kinds {
    check_router_refusal_entries(
      &mut system,
      &parent,
      || build_with_head("dangling"),
      "dangling",
      default_disp,
      default_mb,
      |_, source| assert!(source.contains("not-defined"), "{label}: dangling head alias: {source}"),
    );
    check_router_refusal_entries(
      &mut system,
      &parent,
      || build_with_head("bal"),
      "bal",
      default_disp,
      default_mb,
      |path, source| {
        let prefix = format!("Configuration for Actor[{path}#");
        let suffix = "] is invalid - you can not use a 'BalancingDispatcher' as a Router's dispatcher, you can however use it for the routees.";
        assert!(source.starts_with(&prefix) && source.ends_with(suffix), "{label}: {source}");
      },
    );
    check_router_refusal_entries(
      &mut system,
      &parent,
      || build_with_head("bal").with_mailbox("missing"),
      "bal",
      default_disp,
      "missing",
      |_, source| assert_eq!(source, "Mailbox Type [missing] not configured", "{label}: bal + missing mailbox"),
    );
  }

  // Plain actor error text remains unchanged (`ActorRefProvider.scala:723-725`).
  let plain = match system.actor_of_named(Props::empty().with_mailbox("missing"), "plain") {
    | Err(ActorCreationError::Configuration(error)) => error,
    | other => panic!("expected plain ConfigurationError, got {other:?}"),
  };
  assert_eq!(
    plain.to_string(),
    "configuration problem while creating [fraktor://RouterRefusals/user/plain] with dispatcher [pekko.actor.default-dispatcher] and mailbox [missing]"
  );
  assert_eq!(plain.source().unwrap().to_string(), "Mailbox Type [missing] not configured");
}
