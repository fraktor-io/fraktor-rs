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

use std::sync::{Arc, Mutex, OnceLock};

use fraktor_actor_kernel::kernel::actor::actor_system::{termination::TerminationFuture, ActorSystem};
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId, ExtensionStartup};

#[derive(Clone, Default)]
pub(crate) struct StartupProbe {
  attempts: Arc<Mutex<Vec<u8>>>,
  termination: Arc<OnceLock<TerminationFuture>>,
}

impl StartupProbe {
  pub(crate) fn plan(&self, library: &[u8], listed: &[u8]) -> ExtensionStartup {
    let startup = library.iter().fold(ExtensionStartup::new(), |startup, &id| self.add(startup, id, true));
    listed.iter().fold(startup, |startup, &id| self.add(startup, id, false))
  }

  fn add(&self, startup: ExtensionStartup, id: u8, library: bool) -> ExtensionStartup {
    match id {
      | 1 => self.add_id::<1>(startup, library),
      | 2 => self.add_id::<2>(startup, library),
      | 3 => self.add_id::<3>(startup, library),
      | 4 => self.add_id::<4>(startup, library),
      | _ => panic!("unknown startup extension ID {id}"),
    }
  }

  fn add_id<const ID: u8>(&self, startup: ExtensionStartup, library: bool) -> ExtensionStartup {
    let id = StartupId::<ID>(self.clone());
    if library {
      startup.library_extension(id)
    } else {
      startup.extension(id)
    }
  }

  pub(crate) fn attempts(&self) -> Vec<u8> {
    self.attempts.lock().expect("startup attempts").clone()
  }

  pub(crate) fn terminated(&self) -> bool {
    self.termination.get().and_then(TerminationFuture::result).is_some_and(|outcome| outcome.is_ok())
  }

  pub(crate) fn assert_membership(&self, system: &ActorSystem, attempts: &[u8]) {
    self.assert_registered::<1>(system, attempts);
    self.assert_registered::<3>(system, attempts);
    self.assert_registered::<4>(system, attempts);
  }

  fn assert_registered<const ID: u8>(&self, system: &ActorSystem, attempts: &[u8]) {
    let id = StartupId::<ID>(self.clone());
    assert_eq!(system.has_extension(&id), attempts.contains(&ID), "startup membership for {ID}");
    if attempts.contains(&ID) {
      let instance = system.extension(&id).expect("startup installed extension");
      assert_eq!(instance.0, ID);
    }
  }

  pub(crate) fn failure() -> ExtensionError {
    ExtensionError::new("StartupFactoryFailed", "2")
  }
}

#[derive(Debug)]
struct StartupExtension(u8);

impl Extension for StartupExtension {}

struct StartupId<const ID: u8>(StartupProbe);

impl<const ID: u8> ExtensionId for StartupId<ID> {
  type Ext = StartupExtension;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<StartupExtension, ExtensionError> {
    self.0.attempts.lock().expect("startup attempts").push(ID);
    self.0.termination.get_or_init(|| system.when_terminated());
    if ID == 2 {
      Err(StartupProbe::failure())
    } else {
      Ok(StartupExtension(ID))
    }
  }
}
