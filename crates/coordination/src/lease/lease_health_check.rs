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

//! A check whether the lease resource can be reached.

use alloc::format;
use core::{
  future::ready,
  sync::atomic::{AtomicBool, Ordering},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::WeakActorSystem,
    logging::{LogLevel, LogPublisher},
    scheduler::TaskExecutor,
  },
  pattern::detached::DetachedFuture,
  sync::Arc,
};
use fraktor_actor_port::execution_host;

use super::{
  provider::{LeaseProvider, LeaseProviderError},
  publisher::publisher,
  Lease, LeaseError,
};

/// Acquires a lease and releases it at once, to see whether the lease resource answers.
///
/// The check passes when the lease was acquired, and also when another owner holds it. It fails
/// when the lease reports a failure. Once it passed it always passes, without asking the resource
/// again (`LeaseHealthCheck.scala:32-46`).
pub struct LeaseHealthCheck {
  inner: Arc<Inner>,
  dispatcher: Arc<dyn TaskExecutor>,
}

struct Inner {
  lease: Arc<dyn Lease>,
  passed: AtomicBool,
  log: Option<LogPublisher>,
}

impl Inner {
  /// Returns whether `acquired` shows that the lease resource answers, and gives the lease back.
  fn judge(&self, acquired: Result<bool, LeaseError>, dispatcher: Arc<dyn TaskExecutor>) -> bool {
    let (level, returned) = match &acquired {
      | Ok(acquired) => (LogLevel::Info, format!("{acquired}")),
      | Err(error @ (LeaseError::Failed(_) | LeaseError::TimedOut(_))) => {
        (LogLevel::Warning, format!("a lease failure {error}"))
      },
      | Err(LeaseError::AskTimedOut(error)) => (LogLevel::Warning, format!("an ask timeout {error}")),
      | Err(LeaseError::Other(error)) => (LogLevel::Warning, format!("a failure {error}")),
    };
    if acquired.is_ok() {
      self.passed.store(true, Ordering::Release);
    }
    if let Some(log) = &self.log {
      let settings = self.lease.settings();
      log.log(level, "lease {} from {} returned {}", &[settings.lease_name(), settings.owner_name(), &returned]);
    }
    if matches!(acquired, Ok(true)) {
      // The release goes on, and nobody waits for it.
      drop(DetachedFuture::start(self.lease.release(), dispatcher));
    }
    acquired.is_ok()
  }
}

impl LeaseHealthCheck {
  /// Creates a check with a lease of its own from the section at `config_path`.
  ///
  /// The lease and its owner have random names.
  ///
  /// # Errors
  ///
  /// Fails as [`LeaseProvider::get_lease`] does.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  pub fn new(system: &WeakActorSystem, config_path: &str) -> Result<Self, LeaseProviderError> {
    let host = execution_host();
    let id = format!("{:016x}{:016x}", host.random_u64(), host.random_u64());
    let provider = LeaseProvider::get(system)?;
    let lease = provider.get_lease(&format!("lease-{id}"), config_path, &format!("owner-{id}"))?;
    Ok(Self::with_lease(system, lease))
  }

  /// Creates a check that uses `lease`, as a subclass in Pekko that overrides `lease` does
  /// (`LeaseHealthCheck.scala:59`).
  #[must_use]
  pub fn with_lease(system: &WeakActorSystem, lease: Arc<dyn Lease>) -> Self {
    let inner = Inner { lease, passed: AtomicBool::new(false), log: publisher(system, "LeaseHealthCheck") };
    Self { inner: Arc::new(inner), dispatcher: system.default_task_executor() }
  }

  /// Returns whether the lease resource answers.
  ///
  /// The check goes on when the caller drops the future. The future itself fails only when the
  /// lease panics or the dispatcher of the system refuses its work.
  pub fn check(&self) -> DetachedFuture<bool> {
    let dispatcher = Arc::clone(&self.dispatcher);
    if self.inner.passed.load(Ordering::Acquire) {
      return DetachedFuture::start(ready(true), dispatcher);
    }
    let inner = Arc::clone(&self.inner);
    let acquire = inner.lease.acquire();
    let releaser = Arc::clone(&dispatcher);
    DetachedFuture::start(async move { inner.judge(acquire.await, releaser) }, dispatcher)
  }
}
