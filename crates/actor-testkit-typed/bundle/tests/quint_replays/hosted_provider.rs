// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A typed system whose actor references come from a provider with a host.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::actor::{
  actor_path::ActorPath,
  actor_ref::ActorRef as ClassicActorRef,
  actor_ref_provider::{ActorOfRequest, ActorRefProvider, LocalActorRefProvider},
  error::ActorCreationError,
  setup::{ActorSystemSetup, BootstrapSetup},
  ProviderSelection,
};
use fraktor_actor_typed_kernel::{actor_system::ActorSystem, behavior::Behaviors};

pub(crate) const PORT: u16 = 2552;

/// Resolves a path as `RemoteActorRefProvider.resolveActorRef(path: String)` does
/// (`RemoteActorRefProvider.scala:588-615`), without a transport.
struct HostedProvider {
  local: LocalActorRefProvider,
  address: Address,
}

impl ActorRefProvider for HostedProvider {
  fn root_path(&self) -> &ActorPath {
    self.local.root_path()
  }

  fn default_address(&self) -> Option<&Address> {
    Some(&self.address)
  }

  fn external_address_for(&self, address: &Address) -> Option<Address> {
    self.local.external_address_for(address)
  }

  fn root_guardian_at(&self, address: &Address) -> ClassicActorRef {
    self.local.root_guardian_at(address)
  }

  fn actor_of(&self, request: ActorOfRequest<'_>) -> Result<ClassicActorRef, ActorCreationError> {
    self.local.actor_of(request)
  }

  fn resolve_actor_ref(&self, path: &ActorPath) -> ClassicActorRef {
    self.local.resolve_actor_ref(path)
  }

  fn resolve_actor_ref_str(&self, path: &str) -> ClassicActorRef {
    match ActorPath::from_string(path) {
      | Some(parsed) if parsed == ClassicActorRef::ignore().path() => ClassicActorRef::ignore(),
      | Some(parsed) if *parsed.root().address() == self.address => self.local.resolve_elements(&parsed),
      | Some(parsed) if parsed.root().address().host().is_some() => ClassicActorRef::for_remote_path(parsed),
      | Some(parsed) if parsed.root() != self.root_path().root() => self.local.empty_ref(parsed),
      | _ => self.local.resolve_actor_ref_str(path),
    }
  }
}

/// Starts the system `name`, which others reach at `host` and [`PORT`].
pub(crate) fn hosted_system(name: &str, host: &str) -> ActorSystem<String> {
  let address = Address::with_host_port("fraktor", name, host, PORT);
  let factory = move |local: LocalActorRefProvider| {
    Ok(Arc::new(HostedProvider { local, address: address.clone() }) as Arc<dyn ActorRefProvider>)
  };
  let selection = ProviderSelection::Custom(String::from("hosted"));
  let bootstrap = BootstrapSetup::new().with_actor_ref_provider_factory(selection, Arc::new(factory));
  let setup = ActorSystemSetup::empty().with_setup(bootstrap);
  ActorSystem::try_with_setup(Behaviors::empty(), name, Arc::new(ChannelBoundary::new()), setup)
    .expect("the system starts")
}
