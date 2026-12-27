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

//! Unit tests for [`LocalActorRefProvider`](super::LocalActorRefProvider).

use alloc::boxed::Box;
use std::sync::Mutex as StdMutex;

use crate::kernel::actor::actor_ref_provider::{ActorRefProvider, LocalActorRefProvider};
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup};
use crate::kernel::actor::ProviderSelection;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

#[test]
fn a_kept_provider_does_not_keep_the_system() {
  let kept: Arc<StdMutex<Option<LocalActorRefProvider>>> = Arc::default();
  let slot = Arc::clone(&kept);
  let factory = move |local: LocalActorRefProvider| {
    assert!(local.owner().upgrade().is_none(), "the provider comes before the system");
    *slot.lock().unwrap() = Some(local.clone());
    Ok(Arc::from(Box::new(local) as Box<dyn ActorRefProvider>))
  };
  let bootstrap = BootstrapSetup::new().with_actor_ref_provider_factory(ProviderSelection::Local, Arc::new(factory));
  let setup = ActorSystemSetup::empty().with_setup(bootstrap);
  let system = ActorSystem::with_setup("WeakProvider", Arc::new(ChannelBoundary::new()), setup);
  let local = kept.lock().unwrap().take().expect("the factory ran");
  let handle = local.system.get().expect("the system is known").clone();
  assert!(handle.upgrade().is_some());

  drop(system.terminate());
  drop(system);

  assert!(handle.upgrade().is_none(), "the provider must not own the system");
  assert!(local.owner().upgrade().is_none());
}
