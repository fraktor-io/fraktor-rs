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

//! An actor system whose shard no one runs, for tests that only serialize. Its remote provider resolves the paths of
//! other systems, and nobody sends to them.

use std::{
  future::{ready, Future},
  pin::Pin,
  slice,
  sync::{Arc, LazyLock},
  time::{Duration, Instant},
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    setup::{ActorProtocol, ActorSystemSetup, BootstrapSetup},
    ProviderSelection,
  },
  dispatch::{SystemMessage, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
  message::Message,
  serialization::setup::SerializationSetup,
  Done,
};
use fraktor_remote_kernel::kernel::{
  artery::artery_settings::{AdvancedSettings, AdvancedValues, ArterySettings},
  remote_provider::{
    transport::{RemoteTransport, RemoteTransportError},
    RemoteActorRef, RemoteActorRefProviderFactory, RemoteSettings,
  },
  serialization::ArterySerializationSetup,
};

struct TestBoundary;

impl ShardBoundary for TestBoundary {
  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);
    Some(STARTED.elapsed())
  }
}

/// Knows the address of its system only.
struct AddressOnly(Address);

impl RemoteTransport for AddressOnly {
  fn start(&self) -> Result<(), RemoteTransportError> {
    Ok(())
  }

  fn addresses(&self) -> &[Address] {
    slice::from_ref(&self.0)
  }

  fn default_address(&self) -> Option<&Address> {
    Some(&self.0)
  }

  fn local_address_for_remote(&self, _remote: &Address) -> Result<Address, RemoteTransportError> {
    Ok(self.0.clone())
  }

  fn send(
    &self,
    message: &Message,
    _sender: Option<&ActorRef>,
    _recipient: RemoteActorRef<'_>,
  ) -> Result<(), RemoteTransportError> {
    panic!("nobody sends {message:?} here")
  }

  fn send_system_message(
    &self,
    message: &SystemMessage,
    _recipient: RemoteActorRef<'_>,
  ) -> Result<(), RemoteTransportError> {
    panic!("nobody sends {message:?} here")
  }

  fn quarantine(&self, address: &Address, _uid: Option<i64>, reason: &str) {
    panic!("{address:?} is quarantined: {reason}")
  }

  fn system_uid(&self) -> i64 {
    1
  }

  fn shutdown(&self) -> Pin<Box<dyn Future<Output = Result<Done, RemoteTransportError>> + Send>> {
    Box::pin(ready(Ok(Done)))
  }
}

/// Selects a `RemoteActorRefProvider` that is reached at `address` and takes the paths of Pekko too.
fn remote_provider_setup(address: Address) -> BootstrapSetup {
  let advanced = AdvancedValues { dispatcher: INTERNAL_DISPATCHER_ID.to_owned(), ..AdvancedValues::default() };
  let artery = ArterySettings::new(AdvancedSettings::new(advanced).expect("valid settings"))
    .with_accept_protocol_names(&[ActorProtocol::Fraktor, ActorProtocol::Pekko])
    .expect("both protocols");
  let settings = RemoteSettings { artery, warn_about_direct_use: false, ..RemoteSettings::default() };
  let factory = RemoteActorRefProviderFactory::new(settings, move |_| {
    Ok(Arc::new(AddressOnly(address.clone())) as Arc<dyn RemoteTransport>)
  });
  BootstrapSetup::new().with_actor_ref_provider_factory(ProviderSelection::Remote, Arc::new(factory))
}

/// A system with the serializers of remoting, and an address of its own.
pub(crate) fn start_system() -> ActorSystem {
  start_system_with(ActorSystemSetup::empty())
}

/// As [`start_system`], with the serializers and types of `setup` as well.
pub(crate) fn start_system_with(setup: ActorSystemSetup) -> ActorSystem {
  start_system_from(setup, ArterySerializationSetup::with_default_address)
}

/// As [`start_system_with`], with the serializers that `remoting` returns for the address of the system.
pub(crate) fn start_system_from(
  setup: ActorSystemSetup,
  remoting: impl FnOnce(Address) -> SerializationSetup,
) -> ActorSystem {
  let address = Address::with_host_port("pekko", "serializers", "127.0.0.1", 25520);
  let setup = remoting(address.clone()).prepend_to(setup.with_setup(remote_provider_setup(address)));
  ActorSystem::with_setup("serializers", Arc::new(TestBoundary), setup)
}
