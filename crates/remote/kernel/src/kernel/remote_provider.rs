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

//! The provider of the actor references of a system that other systems can reach
//! (`RemoteActorRefProvider.scala`).
//!
//! [`RemoteActorRefProviderFactory`] goes into the
//! [`BootstrapSetup`](fraktor_actor_kernel::kernel::actor::setup::BootstrapSetup) of a system. The
//! provider that it makes keeps the local provider for what concerns this system, and leads every path
//! of another system to a reference that sends through a
//! [`RemoteTransport`](transport::RemoteTransport).
//!
//! What a path, a watch and the settings lead to is decided in
//! `fraktor_remote_kernel_domain::remote_provider`.

mod daemon_placeholder;
mod provider_internals;
mod provider_remote_endpoint;
mod provider_start;
mod refused_address;
mod remote_actor_ref;
mod remote_actor_ref_provider;
mod remote_actor_ref_provider_factory;
mod remote_dead_letter_unwrapper;
mod remote_settings;
mod resolve_cache_pool;
pub mod transport;

pub use remote_actor_ref::RemoteActorRef;
pub use remote_actor_ref_provider::RemoteActorRefProvider;
pub use remote_actor_ref_provider_factory::RemoteActorRefProviderFactory;
pub use remote_settings::RemoteSettings;
