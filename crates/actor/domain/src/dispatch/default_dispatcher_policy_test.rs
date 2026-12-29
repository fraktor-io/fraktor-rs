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

use core::time::Duration;

use super::{
  ActorExecutorPlacement, DefaultDispatcherPolicy, DispatcherKindTag, ExecutionContextTarget, UnavailableExecutor,
};

#[test]
fn pinned_registration_sets_pinned_even_for_default_id() {
  assert_eq!(DefaultDispatcherPolicy::kind_after_registration(true, None, true), DispatcherKindTag::Pinned);
  assert_eq!(
    DefaultDispatcherPolicy::kind_after_registration(true, Some(DispatcherKindTag::Default), true),
    DispatcherKindTag::Pinned
  );
  assert_eq!(DefaultDispatcherPolicy::kind_after_registration(false, None, true), DispatcherKindTag::Pinned);
}

#[test]
fn shared_registration_restores_default_for_default_id_and_fork_join_for_others() {
  assert_eq!(
    DefaultDispatcherPolicy::kind_after_registration(true, Some(DispatcherKindTag::Pinned), false),
    DispatcherKindTag::Default
  );
  assert_eq!(
    DefaultDispatcherPolicy::kind_after_registration(false, Some(DispatcherKindTag::Pinned), false),
    DispatcherKindTag::ForkJoin
  );
  assert_eq!(
    DefaultDispatcherPolicy::kind_after_registration(false, Some(DispatcherKindTag::Balancing), false),
    DispatcherKindTag::Balancing
  );
}

#[test]
fn resolve_kind_prefers_configured_kind_over_implicit_default() {
  assert_eq!(
    DefaultDispatcherPolicy::resolve_kind(true, false, Some(DispatcherKindTag::Pinned)),
    Some(DispatcherKindTag::Pinned)
  );
  assert_eq!(DefaultDispatcherPolicy::resolve_kind(true, false, None), Some(DispatcherKindTag::Default));
  assert_eq!(DefaultDispatcherPolicy::resolve_kind(false, true, None), Some(DispatcherKindTag::ForkJoin));
  assert_eq!(DefaultDispatcherPolicy::resolve_kind(false, false, None), None);
}

#[test]
fn pinned_default_is_never_overridden_by_bootstrap_context() {
  assert!(!DefaultDispatcherPolicy::allows_bootstrap_override(true, false, true, false));
  assert!(!DefaultDispatcherPolicy::allows_bootstrap_override(false, false, true, false));
  assert!(DefaultDispatcherPolicy::allows_bootstrap_override(true, true, false, false));
  assert!(!DefaultDispatcherPolicy::allows_bootstrap_override(false, true, false, false));
  assert!(DefaultDispatcherPolicy::allows_bootstrap_override(false, false, false, false));
}

#[test]
fn a_dispatcher_that_names_an_executor_never_takes_the_bootstrap_context() {
  for is_default in [false, true] {
    for has_shared in [false, true] {
      for has_pinned in [false, true] {
        assert!(!DefaultDispatcherPolicy::allows_bootstrap_override(is_default, has_shared, has_pinned, true));
      }
    }
  }
}

#[test]
fn only_the_default_executor_can_use_the_given_context() {
  for own in [None, Some("dispatcher")] {
    for given in [None, Some("bootstrap")] {
      let missing = UnavailableExecutor;
      assert_eq!(DefaultDispatcherPolicy::fallback_factory(true, own, given), own.ok_or(missing));
      assert_eq!(DefaultDispatcherPolicy::fallback_factory(false, own, given), given.or(own).ok_or(missing));
    }
  }
}

#[test]
fn actor_placement_chooses_dedicated_pinned_when_default_is_pinned() {
  assert_eq!(DefaultDispatcherPolicy::actor_placement(true, false), ActorExecutorPlacement::SharedPoolSlot);
  assert_eq!(DefaultDispatcherPolicy::actor_placement(true, true), ActorExecutorPlacement::SharedPoolSlot);
  assert_eq!(DefaultDispatcherPolicy::actor_placement(false, true), ActorExecutorPlacement::DedicatedPinnedExecutor);
  assert_eq!(DefaultDispatcherPolicy::actor_placement(false, false), ActorExecutorPlacement::Manual);
}

#[test]
fn pinned_non_default_without_slot_selects_pinned_dedicated() {
  for has_builtin in [false, true] {
    for has_default in [false, true] {
      for has_pool in [false, true] {
        assert_eq!(
          DefaultDispatcherPolicy::execution_context_target(
            Some(DispatcherKindTag::Pinned),
            false,
            false,
            has_builtin,
            has_default,
            has_pool,
          ),
          ExecutionContextTarget::PinnedDedicated
        );
      }
    }
  }
}

/// `Dispatchers.scala:218-232`, `AbstractDispatcher.scala:372`: the first time that is
/// given is the setting, and it is a deadline from one millisecond on.
#[test]
fn own_throughput_deadline_precedes_the_default_one_and_zero_turns_it_off() {
  let below = Duration::from_nanos(999_999);
  let least = Duration::from_millis(1);
  let long = Duration::from_millis(20);

  for (own, default_own, expected) in [
    (None, None, None),
    (None, Some(Duration::ZERO), None),
    (None, Some(below), None),
    (None, Some(least), Some(least)),
    (Some(least), None, Some(least)),
    (Some(least), Some(long), Some(least)),
    (Some(long), Some(Duration::ZERO), Some(long)),
    (Some(Duration::MAX), Some(long), Some(Duration::MAX)),
    (Some(Duration::ZERO), Some(long), None),
    (Some(below), Some(long), None),
  ] {
    let found = DefaultDispatcherPolicy::resolve_throughput_deadline(own, default_own);
    assert_eq!(found, expected, "own {own:?}, default {default_own:?}");
  }
}
