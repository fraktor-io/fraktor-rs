// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The extension that makes the leases of an actor system.

use alloc::{borrow::ToOwned, collections::BTreeMap};
use core::cell::RefCell;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::WeakActorSystem,
    extension::{Extension, ExtensionError},
    logging::LogPublisher,
  },
  sync::{Arc, LendCell},
};

use super::{lease_key::LeaseKey, slot::Slot, LeaseProviderError, LeaseProviderExtension};
use crate::lease::{config::CoordinationSetup, publisher::publisher, Lease, LeaseSettings};

/// Makes and keeps the leases of an actor system.
///
/// The [`CoordinationSetup`] of the system has the sections and the implementations.
pub struct LeaseProvider {
  system: WeakActorSystem,
  setup: CoordinationSetup,
  slots: LendCell<RefCell<BTreeMap<LeaseKey, Arc<Slot>>>>,
  log: Option<LogPublisher>,
}

impl Extension for LeaseProvider {}

impl LeaseProvider {
  /// Returns the provider of `system`, which the first caller creates.
  ///
  /// # Errors
  ///
  /// Fails when the system cannot register the extension.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  pub fn get(system: &WeakActorSystem) -> Result<Arc<Self>, ExtensionError> {
    system.register_extension_with(&LeaseProviderExtension, |system| Ok(Self::new(system)))
  }

  pub(super) fn new(system: &WeakActorSystem) -> Self {
    let setup = system.read_setup(|setup| setup.get::<CoordinationSetup>().cloned()).flatten().unwrap_or_default();
    Self {
      system: system.clone(),
      setup,
      slots: LendCell::new(RefCell::new(BTreeMap::new())),
      log: publisher(system, "LeaseProvider"),
    }
  }

  /// Returns the lease `lease_name` with the section at `config_path` for `owner_name`, for example
  /// the host and port of the actor system.
  ///
  /// The first lookup makes the lease, and every other one with the same three names returns the
  /// same instance. Callers wait while another one makes it. A failure is not kept
  /// (`LeaseProvider.scala:63-97`).
  ///
  /// # Errors
  ///
  /// Fails when the section is missing or not valid, when it names no registered implementation, or
  /// when the implementation fails. The last two are logged as an error, before another caller can try
  /// again. An implementation that looks up the lease that it is making gets
  /// [`LeaseProviderError::RecursiveLookup`], and so does a subscriber of that error that runs on the
  /// thread that logs it. When neither the execution host nor the boundary of the system names the
  /// caller, such a lookup never returns.
  pub fn get_lease(
    &self,
    lease_name: &str,
    config_path: &str,
    owner_name: &str,
  ) -> Result<Arc<dyn Lease>, LeaseProviderError> {
    let key = LeaseKey {
      lease_name: lease_name.to_owned(),
      config_path: config_path.to_owned(),
      owner_name: owner_name.to_owned(),
    };
    let caller = self.system.caller_context_id();
    loop {
      let slot = self.slot(&key);
      // As in `computeIfAbsent`, the key is taken until the error is logged, so no other caller overtakes it.
      let answer = slot.get_or_create(caller, || self.make_lease(&key).inspect_err(|error| self.report(&key, error)));
      let retired = match &answer {
        // The slot is still in use: a caller further up this stack makes the lease.
        | Some(Ok(_) | Err(LeaseProviderError::RecursiveLookup)) => false,
        | Some(Err(_)) | None => true,
      };
      if retired {
        self.remove(&key, &slot);
      }
      if let Some(answer) = answer {
        return answer;
      }
    }
  }

  fn slot(&self, key: &LeaseKey) -> Arc<Slot> {
    let slots = self.slots.lend().expect("nobody takes the slots out");
    let slot = Arc::clone(slots.borrow_mut().entry(key.clone()).or_insert_with(|| Arc::new(Slot::new())));
    slot
  }

  /// Removes `slot`, but not one that another caller has put in its place.
  fn remove(&self, key: &LeaseKey, slot: &Arc<Slot>) {
    let slots = self.slots.lend().expect("nobody takes the slots out");
    let mut slots = slots.borrow_mut();
    if slots.get(key).is_some_and(|current| Arc::ptr_eq(current, slot)) {
      slots.remove(key);
    }
  }

  fn make_lease(&self, key: &LeaseKey) -> Result<Arc<dyn Lease>, LeaseProviderError> {
    let config = self
      .setup
      .lease_config(&key.config_path)
      .ok_or_else(|| LeaseProviderError::ConfigurationNotFound { config_path: key.config_path.clone() })?;
    let settings = LeaseSettings::from_config(config, &key.lease_name, &key.owner_name)?;
    let lease_class = settings.lease_config().lease_class().unwrap_or_default().to_owned();
    if lease_class.is_empty() {
      return Err(LeaseProviderError::EmptyLeaseClass);
    }
    let Some(implementation) = self.setup.implementation(&lease_class) else {
      return Err(LeaseProviderError::UnknownLeaseClass { lease_class });
    };
    implementation
      .create(settings, &self.system)
      .map_err(|cause| LeaseProviderError::CreationFailed { lease_class, cause })
  }

  /// Logs the failures that Pekko logs. The others leave `getLease` before its `log.error`
  /// (`LeaseProvider.scala:69-94`, `:106`).
  fn report(&self, key: &LeaseKey, error: &LeaseProviderError) {
    let (LeaseProviderError::UnknownLeaseClass { lease_class }
    | LeaseProviderError::CreationFailed { lease_class, .. }) = error
    else {
      return;
    };
    if let Some(log) = &self.log {
      log.error(
        Arc::new(error.clone()),
        "Invalid lease configuration for leaseName [{}], configPath [{}] lease-class [{}]. The name must be \
         registered in the CoordinationSetup of the system, and its implementation must make a lease.",
        &[&key.lease_name, &key.config_path, lease_class],
      );
    }
  }
}
