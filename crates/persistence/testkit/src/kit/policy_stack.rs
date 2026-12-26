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

use std::{
  mem,
  sync::{Arc, Mutex},
};

use super::{ProcessingPolicy, ProcessingResult};

type Condition<U> = Box<dyn Fn(&str, &U) -> bool + Send + Sync>;

enum PolicyNode<U> {
  PassAll,
  Custom(Arc<dyn ProcessingPolicy<U>>),
  CountNextNCond { remaining: usize, on_trigger: ProcessingResult, cond: Condition<U>, previous: Box<Self> },
}

/// Holds the active [`ProcessingPolicy`] for a testkit storage instance.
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
    let mut guard = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    *guard = PolicyNode::Custom(policy);
  }

  pub(super) fn reset(&self) {
    let mut guard = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    *guard = PolicyNode::PassAll;
  }

  pub(super) fn push_counted_cond(
    &self,
    count: usize,
    on_trigger: ProcessingResult,
    cond: impl Fn(&str, &U) -> bool + Send + Sync + 'static,
  ) {
    if count == 0 {
      return;
    }
    let mut guard = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let previous = mem::replace(&mut *guard, PolicyNode::PassAll);
    *guard =
      PolicyNode::CountNextNCond { remaining: count, on_trigger, cond: Box::new(cond), previous: Box::new(previous) };
  }

  pub(super) fn evaluate(&self, persistence_id: &str, op: &U) -> ProcessingResult {
    let mut guard = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    match &mut *guard {
      | PolicyNode::PassAll => ProcessingResult::Success,
      | PolicyNode::Custom(policy) => policy.try_process(persistence_id, op),
      | PolicyNode::CountNextNCond { remaining, on_trigger, cond, .. } => {
        if *remaining > 0 && cond(persistence_id, op) {
          let outcome = on_trigger.clone();
          *remaining -= 1;
          if *remaining == 0 {
            let old = mem::replace(&mut *guard, PolicyNode::PassAll);
            if let PolicyNode::CountNextNCond { previous, .. } = old {
              *guard = *previous;
            }
          }
          outcome
        } else {
          ProcessingResult::Success
        }
      },
    }
  }
}
