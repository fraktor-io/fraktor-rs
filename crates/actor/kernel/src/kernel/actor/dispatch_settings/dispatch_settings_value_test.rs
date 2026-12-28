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

//! Unit tests for [`DispatchSettings`](super::DispatchSettings).
//!
//! Mirrors the capacity resolution Pekko's `Mailboxes` performs,
//! including the alias chains of `ActorWithBoundedStashSpec`.

use alloc::{format, string::String};
use core::{num::NonZeroUsize, time::Duration};

use super::{
  super::{
    CapacityLimit, DispatchResolutionError, MailboxDefinition, MailboxKind, MailboxRequirement, MailboxSemantics,
    PushTimeout,
  },
  DispatchSettings, DEFAULT_MAILBOX_ID,
};
use crate::kernel::dispatch::DEFAULT_DISPATCHER_ID;
fn limited(bound: usize) -> CapacityLimit {
  CapacityLimit::Limited(NonZeroUsize::new(bound).expect("a positive bound"))
}

#[test]
fn capacity_limit_from_count_reads_zero_as_unlimited() {
  assert_eq!(CapacityLimit::from_count(0), CapacityLimit::Unlimited);
  assert_eq!(CapacityLimit::from_count(3), limited(3));
  assert!(CapacityLimit::Unlimited.allows(usize::MAX));
  assert!(limited(1).allows(0));
  assert!(!limited(1).allows(1));
}

#[test]
fn undefined_names_resolve_to_none_not_an_error() {
  let settings = DispatchSettings::new();
  assert_eq!(settings.resolve_dispatcher("missing"), Ok(None));
  assert_eq!(settings.resolve_mailbox("missing"), Ok(None));
  assert_eq!(
    settings.resolve_capacities(Some("missing"), None),
    Ok((CapacityLimit::Unlimited, CapacityLimit::Unlimited))
  );
}

#[test]
fn bounded_capacity_names_resolve_to_a_bounded_mailbox_of_that_capacity() {
  let mut settings = DispatchSettings::new();
  settings.define_mailbox(DEFAULT_MAILBOX_ID, MailboxDefinition::bounded(30, 40));
  for (name, capacity) in [("bounded-capacity:1", 1), ("bounded-capacity:+7", 7), ("bounded-capacity:5:9", 5)] {
    assert_eq!(
      settings.resolve_mailbox(name),
      Ok(Some(MailboxDefinition::new(Some(limited(capacity)), None).with_push_timeout(PushTimeout::ZERO))),
      "{name}"
    );
    assert_eq!(settings.mailbox_kind(name).map(MailboxKind::semantics), Some(MailboxSemantics::Bounded), "{name}");
    assert_eq!(settings.resolve_push_timeout(None, Some(name)), Ok(PushTimeout::ZERO), "{name}");
  }
}

#[test]
fn builtin_bounded_mailbox_inherits_default_capacity_and_push_timeout() {
  let settings = DispatchSettings::new();
  assert_eq!(
    settings.resolve_mailbox("bounded"),
    Ok(Some(MailboxDefinition::new(Some(limited(1000)), None).with_push_timeout(PushTimeout::DEFAULT)))
  );
  assert_eq!(settings.mailbox_kind("bounded").map(MailboxKind::semantics), Some(MailboxSemantics::Bounded));
  assert_eq!(settings.resolve_push_timeout(None, Some("bounded")), Ok(PushTimeout::DEFAULT));

  let mut custom_default = DispatchSettings::new();
  let half_sec = PushTimeout::from_duration(Duration::from_millis(500));
  custom_default.define_mailbox(DEFAULT_MAILBOX_ID, MailboxDefinition::bounded(12, 0).with_push_timeout(half_sec));
  assert_eq!(
    custom_default.resolve_mailbox("bounded"),
    Ok(Some(MailboxDefinition::new(Some(limited(12)), None).with_push_timeout(half_sec)))
  );
  assert_eq!(custom_default.resolve_push_timeout(None, Some("bounded")), Ok(half_sec));
  assert_eq!(custom_default.resolve_push_timeout(None, Some("bounded-capacity:4")), Ok(PushTimeout::ZERO));
}

#[test]
fn malformed_bounded_capacity_names_are_undefined() {
  let settings = DispatchSettings::new();
  for name in [
    "bounded-capacity:",
    "bounded-capacity:x",
    "bounded-capacity: 3",
    "bounded-capacity:-1",
    "bounded-capacity:0",
    "bounded-capacity:2147483648",
  ] {
    assert_eq!(settings.resolve_mailbox(name), Ok(None), "{name}");
    assert_eq!(settings.mailbox_kind(name).map(MailboxKind::semantics), None, "{name}");
  }
}

#[test]
fn builtin_mailbox_definitions_include_special_queue_names() {
  let settings = DispatchSettings::new();
  let default_bound = Some(limited(1000));
  for (name, capacity, push_timeout) in [
    ("bounded", default_bound, Some(PushTimeout::DEFAULT)),
    ("pekko.actor.mailbox.bounded-queue-based", default_bound, Some(PushTimeout::DEFAULT)),
    ("pekko.actor.mailbox.unbounded-deque-based", None, None),
    ("pekko.actor.mailbox.bounded-deque-based", default_bound, Some(PushTimeout::DEFAULT)),
    ("pekko.actor.mailbox.unbounded-control-aware-queue-based", None, None),
    ("pekko.actor.mailbox.bounded-control-aware-queue-based", default_bound, Some(PushTimeout::DEFAULT)),
    ("pekko.actor.mailbox.logger-queue", None, None),
  ] {
    let mut expected = MailboxDefinition::new(capacity, None);
    expected.push_timeout = push_timeout;
    assert_eq!(settings.resolve_mailbox(name), Ok(Some(expected)), "{name}");
  }
}

#[test]
fn aliases_resolve_through_two_steps() {
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("d1", MailboxDefinition::bounded(10, 20));
  settings.alias_dispatcher("a1", "d1");
  settings.alias_dispatcher("a2", "a1");
  assert_eq!(settings.resolve_dispatcher("a2"), Ok(Some(MailboxDefinition::bounded(10, 20))));
}

#[test]
fn alias_cycle_and_unknown_target_and_depth_are_errors() {
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher("x", "y");
  settings.alias_dispatcher("y", "x");
  assert!(matches!(settings.resolve_dispatcher("x"), Err(DispatchResolutionError::AliasCycle { .. })));
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher("x", "missing");
  assert!(matches!(settings.resolve_dispatcher("x"), Err(DispatchResolutionError::AliasTargetUnknown { .. })));
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("d0", MailboxDefinition::bounded(1, 1));
  for i in 0..25 {
    settings.alias_dispatcher(&format!("a{i}"), &format!("a{}", i + 1));
  }
  settings.alias_dispatcher("a25", "d0");
  assert!(matches!(settings.resolve_dispatcher("a0"), Err(DispatchResolutionError::AliasTooDeep { .. })));
}

#[test]
fn a_chain_of_twenty_aliases_resolves_and_one_more_does_not() {
  let chain = |aliases: usize| {
    let mut settings = DispatchSettings::new();
    settings.define_dispatcher("a0", MailboxDefinition::bounded(1, 1));
    for i in 1..=aliases {
      settings.alias_dispatcher(&format!("a{i}"), &format!("a{}", i - 1));
    }
    settings.resolve_dispatcher(&format!("a{aliases}"))
  };
  assert_eq!(chain(20), Ok(Some(MailboxDefinition::bounded(1, 1))));
  assert_eq!(chain(21), Err(DispatchResolutionError::AliasTooDeep { name: String::from("a21") }));
}

#[test]
fn a_cycle_is_found_wherever_the_chain_enters_it() {
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher("itself", "itself");
  settings.alias_dispatcher("outside", "x");
  settings.alias_dispatcher("x", "y");
  settings.alias_dispatcher("y", "x");
  for name in ["itself", "x", "y", "outside"] {
    let cycle = DispatchResolutionError::AliasCycle { name: String::from(name) };
    assert_eq!(settings.resolve_dispatcher(name), Err(cycle), "from {name}");
  }
}

#[test]
fn the_longest_cycle_that_is_told_apart_has_twenty_names() {
  let resolve_in_cycle_of = |names: usize| {
    let mut settings = DispatchSettings::new();
    for i in 0..names {
      settings.alias_dispatcher(&format!("a{i}"), &format!("a{}", (i + 1) % names));
    }
    settings.resolve_dispatcher("a0")
  };
  assert_eq!(resolve_in_cycle_of(20), Err(DispatchResolutionError::AliasCycle { name: String::from("a0") }));
  assert_eq!(resolve_in_cycle_of(21), Err(DispatchResolutionError::AliasTooDeep { name: String::from("a0") }));
}

#[test]
fn stash_capacity_falls_back_but_mailbox_capacity_does_not() {
  // Re-review N1 of #192: the dispatcher defines a bounded mailbox of
  // 10, the mailbox defines only a stash capacity of 20. The original
  // gives the actor an unlimited mailbox and a stash capacity of 20.
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("d", MailboxDefinition::bounded(10, 99));
  settings.define_mailbox("m", MailboxDefinition::new(None, Some(limited(20))));
  assert_eq!(settings.resolve_capacities(Some("d"), Some("m")), Ok((CapacityLimit::Unlimited, limited(20))));
  // Without the mailbox, both capacities come from the dispatcher.
  assert_eq!(settings.resolve_capacities(Some("d"), None), Ok((limited(10), limited(99))));
  // The stash capacity alone falls back mailbox -> dispatcher.
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("d", MailboxDefinition::new(None, Some(limited(7))));
  settings.define_mailbox("m", MailboxDefinition::new(Some(limited(3)), None));
  assert_eq!(settings.resolve_capacities(Some("d"), Some("m")), Ok((limited(3), limited(7))));
}

#[test]
fn a_push_timeout_comes_from_the_section_that_chose_the_mailbox_and_then_from_the_default_mailbox() {
  let [own, of_dispatcher, of_default] =
    [1, 2, 3].map(|seconds| PushTimeout::from_duration(Duration::from_secs(seconds)));
  let section = MailboxDefinition::bounded(1, 0);
  let mut settings = DispatchSettings::new();
  settings
    .define_mailbox(DEFAULT_MAILBOX_ID, section.with_push_timeout(of_default))
    .define_mailbox("own", section.with_push_timeout(own))
    .define_mailbox("silent", section)
    .define_dispatcher("dispatcher", section.with_push_timeout(of_dispatcher));
  for (dispatcher, mailbox, expected) in [
    (None, None, of_default),
    (Some("dispatcher"), None, of_dispatcher),
    (Some("dispatcher"), Some(""), of_dispatcher),
    (Some("dispatcher"), Some("own"), own),
    (Some("dispatcher"), Some("silent"), of_default),
    (Some("dispatcher"), Some(DEFAULT_MAILBOX_ID), of_default),
    (Some("dispatcher"), Some("bounded-capacity:1"), PushTimeout::ZERO),
  ] {
    assert_eq!(settings.resolve_push_timeout(dispatcher, mailbox), Ok(expected), "{dispatcher:?}, {mailbox:?}");
  }
}

#[test]
fn later_registration_wins_between_definition_and_alias() {
  // A name is either a definition or an alias: defining a name drops
  // its alias, and aliasing a name drops its definition, in both
  // orders and for both kinds.
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("t", MailboxDefinition::bounded(3, 3));
  settings.define_dispatcher("d", MailboxDefinition::new(None, None));
  settings.alias_dispatcher("d", "t");
  assert_eq!(settings.resolve_dispatcher("d"), Ok(Some(MailboxDefinition::bounded(3, 3))));
  settings.define_dispatcher("d", MailboxDefinition::bounded(7, 7));
  assert_eq!(settings.resolve_dispatcher("d"), Ok(Some(MailboxDefinition::bounded(7, 7))));

  // Mailboxes have no aliases in the original (re-review 2, low 1 of #192).
  let mut settings = DispatchSettings::new();
  settings.define_mailbox("m", MailboxDefinition::bounded(3, 3));
  settings.define_mailbox("m", MailboxDefinition::bounded(7, 7));
  assert_eq!(settings.resolve_mailbox("m"), Ok(Some(MailboxDefinition::bounded(7, 7))));
  assert_eq!(settings.resolve_mailbox("t"), Ok(None));
}

#[test]
fn mailbox_kinds_follow_dispatcher_aliases_and_preserve_definitions() {
  let mut settings = DispatchSettings::new();
  settings
    .define_dispatcher("d1", MailboxDefinition::bounded(4, 8))
    .set_dispatcher_mailbox_kind("d1", MailboxKind::BoundedControlAware)
    .alias_dispatcher("a1", "d1")
    .set_mailbox_kind("m1", MailboxKind::UnboundedDeque)
    .define_mailbox("m1", MailboxDefinition::bounded(5, 6));

  assert_eq!(settings.resolve_dispatcher("d1"), Ok(Some(MailboxDefinition::bounded(4, 8))));
  assert_eq!(settings.resolve_mailbox("m1"), Ok(Some(MailboxDefinition::bounded(5, 6))));
  assert_eq!(settings.mailbox_kind("m1").map(MailboxKind::semantics), Some(MailboxSemantics::UnboundedDeque));
  let (terminal, _) = settings.resolve_dispatcher_with_fallback("a1", |_| false).unwrap().unwrap();
  assert_eq!(
    settings.dispatcher_mailbox_kind(terminal, CapacityLimit::Unlimited).as_deref().map(MailboxKind::semantics),
    Some(MailboxSemantics::BoundedControlAware)
  );

  // Aliasing drops a previously registered dispatcher mailbox kind.
  settings.define_dispatcher("d2", MailboxDefinition::default()).alias_dispatcher("d1", "d2");
  let (terminal, _) = settings.resolve_dispatcher_with_fallback("d1", |_| false).unwrap().unwrap();
  assert!(settings.dispatcher_mailbox_kind(terminal, CapacityLimit::Unlimited).is_none());
}

#[test]
fn named_dispatcher_without_mailbox_type_falls_back_to_default_mailbox_not_default_dispatcher_kind() {
  let mut settings = DispatchSettings::new();
  settings
    .set_mailbox_kind(DEFAULT_MAILBOX_ID, MailboxKind::Unbounded)
    .set_dispatcher_mailbox_kind(DEFAULT_DISPATCHER_ID, MailboxKind::UnboundedControlAware)
    .define_dispatcher("plain", MailboxDefinition::default());

  // Naming default-dispatcher itself uses its own configured mailbox-type.
  assert_eq!(
    settings
      .dispatcher_mailbox_kind(DEFAULT_DISPATCHER_ID, CapacityLimit::Unlimited)
      .as_deref()
      .map(MailboxKind::semantics),
    Some(MailboxSemantics::UnboundedControlAware)
  );
  // A named dispatcher that omits mailbox-type still enters lookup(id) because
  // default-dispatcher sets mailbox-type, but Mailboxes.config(id) falls back
  // to default-mailbox rather than default-dispatcher.
  assert_eq!(
    settings.dispatcher_mailbox_kind("plain", CapacityLimit::Unlimited).as_deref().map(MailboxKind::semantics),
    Some(MailboxSemantics::Unbounded)
  );
}

#[test]
fn omitted_and_empty_dispatcher_take_stash_from_default_dispatcher_and_mailbox_capacity_from_default_mailbox() {
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher(DEFAULT_DISPATCHER_ID, MailboxDefinition::bounded(11, 13));
  for dispatcher in [None, Some("")] {
    assert_eq!(
      settings.resolve_capacities(dispatcher, None),
      Ok((CapacityLimit::Unlimited, limited(13))),
      "{dispatcher:?}"
    );
  }
  assert_eq!(settings.resolve_capacities(Some(DEFAULT_DISPATCHER_ID), None), Ok((limited(11), limited(13))));

  let mut with_default_mailbox = settings.clone();
  with_default_mailbox.define_mailbox(DEFAULT_MAILBOX_ID, MailboxDefinition::bounded(30, 40));
  for dispatcher in [None, Some("")] {
    for mailbox in [None, Some(""), Some(DEFAULT_MAILBOX_ID)] {
      assert_eq!(
        with_default_mailbox.resolve_capacities(dispatcher, mailbox),
        Ok((limited(30), limited(13))),
        "{dispatcher:?}, {mailbox:?}"
      );
    }
  }
  assert_eq!(
    with_default_mailbox.resolve_capacities(Some(DEFAULT_DISPATCHER_ID), None),
    Ok((limited(11), limited(13)))
  );
  assert_eq!(
    with_default_mailbox.resolve_capacities(Some(DEFAULT_DISPATCHER_ID), Some(DEFAULT_MAILBOX_ID)),
    Ok((limited(30), limited(13)))
  );

  let mut aliased = DispatchSettings::new();
  aliased
    .define_dispatcher("target", MailboxDefinition::bounded(17, 19))
    .alias_dispatcher(DEFAULT_DISPATCHER_ID, "target");
  for dispatcher in [None, Some("")] {
    assert_eq!(
      aliased.resolve_capacities(dispatcher, None),
      Ok((CapacityLimit::Unlimited, limited(19))),
      "{dispatcher:?}"
    );
  }
  assert_eq!(aliased.resolve_capacities(Some(DEFAULT_DISPATCHER_ID), None), Ok((limited(17), limited(19))));
}

#[test]
fn registered_empty_dispatcher_counts_as_a_named_dispatcher() {
  // The port's contract for a registered "" name, not the original's.
  let mut settings = DispatchSettings::new();
  settings
    .define_dispatcher(DEFAULT_DISPATCHER_ID, MailboxDefinition::bounded(11, 13))
    .define_dispatcher("", MailboxDefinition::bounded(3, 5));
  assert_eq!(settings.resolve_capacities(Some(""), None), Ok((limited(3), limited(5))));
  assert_eq!(settings.resolve_capacities(None, None), Ok((CapacityLimit::Unlimited, limited(13))));

  let mut aliased = DispatchSettings::new();
  aliased.define_dispatcher("head", MailboxDefinition::bounded(3, 5)).alias_dispatcher("", "head");
  assert_eq!(aliased.resolve_capacities(Some(""), None), Ok((limited(3), limited(5))));
}

#[test]
fn stash_capacity_falls_back_to_default_mailbox_at_tail() {
  let mut settings = DispatchSettings::new();
  settings
    .define_dispatcher("d", MailboxDefinition::new(None, None))
    .define_mailbox("custom", MailboxDefinition::new(None, None))
    .define_mailbox(DEFAULT_MAILBOX_ID, MailboxDefinition::new(None, Some(limited(40))));

  for (dispatcher, mailbox) in [
    (None, None),
    (Some(""), None),
    (Some("d"), None),
    (Some("d"), Some("")),
    (Some("d"), Some(DEFAULT_MAILBOX_ID)),
    (Some("d"), Some("custom")),
  ] {
    assert_eq!(
      settings.resolve_capacities(dispatcher, mailbox),
      Ok((CapacityLimit::Unlimited, limited(40))),
      "{dispatcher:?}, {mailbox:?}"
    );
  }

  // Explicit Unlimited stops fallback before default-mailbox.
  let mut explicit_unlimited = DispatchSettings::new();
  explicit_unlimited
    .define_dispatcher("d", MailboxDefinition::new(None, Some(CapacityLimit::Unlimited)))
    .define_mailbox("custom", MailboxDefinition::new(None, Some(CapacityLimit::Unlimited)))
    .define_mailbox(DEFAULT_MAILBOX_ID, MailboxDefinition::new(None, Some(limited(40))));
  assert_eq!(
    explicit_unlimited.resolve_capacities(Some("d"), Some(DEFAULT_MAILBOX_ID)),
    Ok((CapacityLimit::Unlimited, CapacityLimit::Unlimited))
  );
  assert_eq!(
    explicit_unlimited.resolve_capacities(Some("d"), Some("custom")),
    Ok((CapacityLimit::Unlimited, CapacityLimit::Unlimited))
  );
}

#[test]
fn explicit_default_mailbox_prefers_dispatcher_for_stash_capacity() {
  let mut settings = DispatchSettings::new();
  settings
    .define_dispatcher("d", MailboxDefinition::new(None, Some(limited(20))))
    .define_dispatcher("d_no_stash", MailboxDefinition::new(None, None))
    .define_mailbox(DEFAULT_MAILBOX_ID, MailboxDefinition::new(None, Some(limited(40))));

  assert_eq!(
    settings.resolve_capacities(Some("d"), Some(DEFAULT_MAILBOX_ID)),
    Ok((CapacityLimit::Unlimited, limited(20)))
  );
  assert_eq!(settings.resolve_capacities(Some("d"), None), Ok((CapacityLimit::Unlimited, limited(20))));
  assert_eq!(settings.resolve_capacities(Some("d"), Some("")), Ok((CapacityLimit::Unlimited, limited(20))));
  assert_eq!(
    settings.resolve_capacities(Some("d_no_stash"), Some(DEFAULT_MAILBOX_ID)),
    Ok((CapacityLimit::Unlimited, limited(40)))
  );
}

#[test]
fn bounded_default_mailbox_override_controls_mailbox_capacity_per_get_mailbox_type() {
  let mut settings = DispatchSettings::new();
  settings
    .define_dispatcher("d", MailboxDefinition::bounded(10, 20))
    .define_dispatcher("d_no_cap", MailboxDefinition::new(None, None))
    .define_mailbox(DEFAULT_MAILBOX_ID, MailboxDefinition::bounded(30, 40));

  // Explicit default-mailbox uses default-mailbox's mailbox_capacity (does not inherit dispatcher's
  // 10) while stash_capacity still prefers dispatcher (20 over 40).
  assert_eq!(settings.resolve_capacities(Some("d"), Some(DEFAULT_MAILBOX_ID)), Ok((limited(30), limited(20))));
  // Omitted / empty mailbox uses dispatcher's mailbox_capacity (10).
  assert_eq!(settings.resolve_capacities(Some("d"), None), Ok((limited(10), limited(20))));
  assert_eq!(settings.resolve_capacities(Some("d"), Some("")), Ok((limited(10), limited(20))));
  // Omitted / empty mailbox falls back to bounded default-mailbox when dispatcher sets no capacity.
  assert_eq!(settings.resolve_capacities(Some("d_no_cap"), None), Ok((limited(30), limited(40))));
  assert_eq!(settings.resolve_capacities(Some("d_no_cap"), Some("")), Ok((limited(30), limited(40))));
}

#[test]
fn custom_mailbox_stash_falls_back_in_three_steps_without_inheriting_default_mailbox_capacity() {
  let mut settings = DispatchSettings::new();
  settings
    .define_dispatcher("d_with_stash", MailboxDefinition::bounded(10, 20))
    .define_dispatcher("d_no_stash", MailboxDefinition::new(Some(limited(10)), None))
    .define_mailbox("m_bounded_no_stash", MailboxDefinition::new(Some(limited(2)), None))
    .define_mailbox("m_unbounded_no_stash", MailboxDefinition::new(None, None))
    .define_mailbox(DEFAULT_MAILBOX_ID, MailboxDefinition::bounded(30, 40));

  // custom -> dispatcher -> default-mailbox
  assert_eq!(
    settings.resolve_capacities(Some("d_with_stash"), Some("m_bounded_no_stash")),
    Ok((limited(2), limited(20)))
  );
  assert_eq!(
    settings.resolve_capacities(Some("d_no_stash"), Some("m_bounded_no_stash")),
    Ok((limited(2), limited(40)))
  );
  // Custom unbounded mailbox does not inherit default-mailbox's mailbox_capacity.
  assert_eq!(
    settings.resolve_capacities(Some("d_no_stash"), Some("m_unbounded_no_stash")),
    Ok((CapacityLimit::Unlimited, limited(40)))
  );
}

// `Mailboxes.lookupConfigurator` (`Mailboxes.scala:221-225`) reads a
// `bounded-capacity:<N>` id before any configuration.
#[test]
fn a_bounded_capacity_id_is_a_bounded_mailbox_of_that_capacity() {
  let mut settings = DispatchSettings::new();
  settings.define_mailbox("bounded-capacity:5", MailboxDefinition::new(Some(limited(9)), None));
  let definition = settings.resolve_mailbox("bounded-capacity:5").expect("the id resolves");
  assert_eq!(definition, Some(MailboxDefinition::new(Some(limited(5)), None).with_push_timeout(PushTimeout::ZERO)));
  assert!(matches!(settings.mailbox_kind("bounded-capacity:5"), Some(MailboxKind::Bounded)));
  assert_eq!(settings.resolve_capacities(None, Some("bounded-capacity:5")).map(|(mailbox, _)| mailbox), Ok(limited(5)));
}

#[test]
fn a_bounded_capacity_id_without_a_positive_count_names_no_mailbox() {
  let settings = DispatchSettings::new();
  for id in ["bounded-capacity:", "bounded-capacity:0", "bounded-capacity:-1", "bounded-capacity:abc"] {
    assert_eq!(settings.resolve_mailbox(id), Ok(None), "{id}");
    assert!(settings.mailbox_kind(id).is_none(), "{id}");
  }
}

// actor-typed's `reference.conf` defines `pekko.actor.typed.default-mailbox`
// as a `SingleConsumerOnlyUnboundedMailbox`.
#[test]
fn the_typed_default_mailbox_is_a_builtin_single_consumer_unbounded_mailbox() {
  let settings = DispatchSettings::new();
  let id = "pekko.actor.typed.default-mailbox";
  assert_eq!(settings.resolve_mailbox(id), Ok(Some(MailboxDefinition::default())));
  let kind = settings.mailbox_kind(id).expect("built-in typed default mailbox");
  assert!(matches!(kind, MailboxKind::SingleConsumerOnlyUnboundedMailbox));
  assert!(kind.semantics().satisfies(&MailboxRequirement::Semantics(MailboxSemantics::Unbounded)));
  assert!(!kind.semantics().satisfies(&MailboxRequirement::MultipleConsumer));

  let mut overridden = DispatchSettings::new();
  overridden.set_mailbox_kind(id, MailboxKind::Unbounded);
  let overridden_kind = overridden.mailbox_kind(id).expect("overridden typed default mailbox");
  assert!(matches!(overridden_kind, MailboxKind::Unbounded));
  assert!(overridden_kind.semantics().satisfies(&MailboxRequirement::MultipleConsumer));
}

// stream's `reference.conf:28-30` defines `pekko.stream.materializer.mailbox`
// as a `SingleConsumerOnlyUnboundedMailbox`.
#[test]
fn the_stream_materializer_mailbox_is_a_builtin_single_consumer_unbounded_mailbox() {
  let settings = DispatchSettings::new();
  let id = "pekko.stream.materializer.mailbox";
  assert_eq!(settings.resolve_mailbox(id), Ok(Some(MailboxDefinition::default())));
  let kind = settings.mailbox_kind(id).expect("built-in stream materializer mailbox");
  assert!(matches!(kind, MailboxKind::SingleConsumerOnlyUnboundedMailbox));
  assert!(kind.semantics().satisfies(&MailboxRequirement::Semantics(MailboxSemantics::Unbounded)));
  assert!(!kind.semantics().satisfies(&MailboxRequirement::MultipleConsumer));

  let mut overridden = DispatchSettings::new();
  overridden.set_mailbox_kind(id, MailboxKind::Unbounded);
  let overridden_kind = overridden.mailbox_kind(id).expect("overridden stream materializer mailbox");
  assert!(matches!(overridden_kind, MailboxKind::Unbounded));
  assert!(overridden_kind.semantics().satisfies(&MailboxRequirement::MultipleConsumer));
}

// stream's `reference.conf:35, 204` aliases `pekko.stream.materializer.blocking-io-dispatcher`
// and the deprecated `pekko.stream.default-blocking-io-dispatcher` to
// `pekko.actor.default-blocking-io-dispatcher` unless overridden.
#[test]
fn the_stream_blocking_io_dispatchers_alias_default_blocking_io_by_default() {
  let default_blocking = "pekko.actor.default-blocking-io-dispatcher";
  for id in ["pekko.stream.materializer.blocking-io-dispatcher", "pekko.stream.default-blocking-io-dispatcher"] {
    let settings = DispatchSettings::new();
    assert_eq!(settings.resolve_dispatcher(id), Ok(None), "{id}");
    assert_eq!(
      settings.resolve_dispatcher_with_fallback(id, |target| target == default_blocking),
      Ok(Some((default_blocking, None))),
      "{id}"
    );

    let mut aliased = DispatchSettings::new();
    aliased.alias_dispatcher(id, "custom-io");
    assert_eq!(
      aliased.resolve_dispatcher_with_fallback(id, |target| target == "custom-io"),
      Ok(Some(("custom-io", None))),
      "{id}"
    );

    let mut defined = DispatchSettings::new();
    defined.define_dispatcher(id, MailboxDefinition::bounded(4, 8));
    assert_eq!(defined.resolve_dispatcher(id), Ok(Some(MailboxDefinition::bounded(4, 8))), "{id}");
  }
}

// Both lines of `reference.conf` name the actor dispatcher, not each other.
#[test]
fn an_alias_of_one_stream_blocking_io_dispatcher_leaves_the_other() {
  let default_blocking = "pekko.actor.default-blocking-io-dispatcher";
  let materializer = "pekko.stream.materializer.blocking-io-dispatcher";
  let deprecated = "pekko.stream.default-blocking-io-dispatcher";
  for (redirected, other) in [(materializer, deprecated), (deprecated, materializer)] {
    let mut settings = DispatchSettings::new();
    settings.alias_dispatcher(redirected, "custom-io");
    let known = |target: &str| target == default_blocking || target == "custom-io";
    assert_eq!(settings.resolve_dispatcher_with_fallback(redirected, known), Ok(Some(("custom-io", None))));
    assert_eq!(settings.resolve_dispatcher_with_fallback(other, known), Ok(Some((default_blocking, None))));
  }
}

#[test]
fn single_consumer_mailbox_types_match_pekko_queue_markers() {
  let settings = DispatchSettings::new();
  for (name, required, shareable) in [
    ("org.apache.pekko.dispatch.SingleConsumerOnlyUnboundedMailbox", MailboxSemantics::Unbounded, false),
    ("org.apache.pekko.dispatch.NonBlockingBoundedMailbox", MailboxSemantics::Bounded, true),
  ] {
    let kind = settings.mailbox_kind(name).expect("built-in mailbox type");
    assert!(kind.semantics().satisfies(&MailboxRequirement::Semantics(required)));
    assert_eq!(kind.semantics().satisfies(&MailboxRequirement::MultipleConsumer), shareable);
    assert!(!kind.semantics().satisfies(&MailboxRequirement::Deque));
  }
}
