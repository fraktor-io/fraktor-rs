// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Thread-safe stackable policy slot matching Pekko `ProcessingPolicy.DefaultPolicies`
//! (`ProcessingPolicy.scala:55-135`, `TestOps.scala:36-120`).

#[cfg(test)]
#[path = "policy_stack_test.rs"]
mod tests;

use std::{
  mem,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, MutexGuard,
  },
};

use fraktor_actor_kernel::kernel::UserValue;

use super::{ProcessingPolicy, ProcessingResult};

type Condition<U> = Box<dyn Fn(&str, &U) -> bool + Send + Sync>;

enum PolicyNode<U> {
  PassAll,
  /// Its drop may panic, and a system drops the policies of all its storages together.
  Custom(UserValue<Arc<dyn ProcessingPolicy<U>>>),
  CountNextNCond(Arc<CountNextNCond<U>>),
}

impl<U> Clone for PolicyNode<U> {
  fn clone(&self) -> Self {
    match self {
      | Self::PassAll => Self::PassAll,
      | Self::Custom(policy) => Self::Custom(UserValue::new(Arc::clone(policy))),
      | Self::CountNextNCond(counted) => Self::CountNextNCond(Arc::clone(counted)),
    }
  }
}

struct CountNextNCond<U> {
  remaining: AtomicUsize,
  on_trigger: ProcessingResult,
  /// Its drop may panic.
  cond: UserValue<Condition<U>>,
  previous: PolicyNode<U>,
}

/// Holds the active [`ProcessingPolicy`] for a testkit storage instance.
///
/// Like the `AtomicReference` of Pekko (`TestKitStorage.scala:185-192`), the lock guards only the
/// reference: policies run, and replaced policies are dropped, after it is released.
pub(super) struct PolicySlot<U> {
  inner: Mutex<PolicyNode<U>>,
}

impl<U> Default for PolicySlot<U> {
  fn default() -> Self {
    Self::new()
  }
}

impl<U> PolicySlot<U> {
  pub(super) fn new() -> Self {
    Self { inner: Mutex::new(PolicyNode::PassAll) }
  }

  pub(super) fn set_custom(&self, policy: Arc<dyn ProcessingPolicy<U>>) {
    self.replace(PolicyNode::Custom(UserValue::new(policy)));
  }

  pub(super) fn reset(&self) {
    self.replace(PolicyNode::PassAll);
  }

  /// Installs a policy that refuses the next `count` operations that `cond` matches.
  ///
  /// With a `count` of 0 it refuses none, and no operation ever makes the policy below it active
  /// again (`ProcessingPolicy.scala:118-128`).
  pub(super) fn push_counted_cond(
    &self,
    count: usize,
    on_trigger: ProcessingResult,
    cond: impl Fn(&str, &U) -> bool + Send + Sync + 'static,
  ) {
    let cond = UserValue::new(Box::new(cond) as Condition<U>);
    let mut guard = self.lock();
    let previous = mem::replace(&mut *guard, PolicyNode::PassAll);
    *guard = PolicyNode::CountNextNCond(Arc::new(CountNextNCond {
      remaining: AtomicUsize::new(count),
      on_trigger,
      cond,
      previous,
    }));
  }

  /// Asks only the active policy. An operation that a counted policy does not match succeeds
  /// without asking the policy below it, which becomes active again once the count is used up
  /// (`ProcessingPolicy.scala:68,75,93-130`, `TestOps.scala:44-48,87-91`).
  ///
  /// The operation that uses the count up sets the policy below whatever the slot holds by then, so
  /// a policy that was set during that operation is lost, as in Pekko (`TestOps.scala:114-117`,
  /// `TestKitStorage.scala:185-190`).
  pub(super) fn evaluate(&self, persistence_id: &str, op: &U) -> ProcessingResult {
    let active = self.lock().clone();
    match active {
      | PolicyNode::PassAll => ProcessingResult::Success,
      | PolicyNode::Custom(policy) => policy.try_process(persistence_id, op),
      | PolicyNode::CountNextNCond(counted) => {
        if !(counted.cond)(persistence_id, op) {
          return ProcessingResult::Success;
        }
        let counted_down =
          counted.remaining.try_update(Ordering::AcqRel, Ordering::Acquire, |remaining| remaining.checked_sub(1));
        match counted_down {
          | Err(_) => return ProcessingResult::Success,
          | Ok(1) => self.replace(counted.previous.clone()),
          | Ok(_) => {},
        }
        counted.on_trigger.clone()
      },
    }
  }

  fn replace(&self, policy: PolicyNode<U>) {
    let replaced = mem::replace(&mut *self.lock(), policy);
    drop(replaced);
  }

  fn lock(&self) -> MutexGuard<'_, PolicyNode<U>> {
    self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }
}
