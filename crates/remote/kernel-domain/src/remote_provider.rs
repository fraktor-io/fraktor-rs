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

//! What the provider of a remote actor system decides about paths, watches, new actors and its own start
//! (`RemoteActorRefProvider.scala`).

mod actor_of_route;
mod address_match;
mod external_address_route;
mod merged_scope;
mod path_text;
mod resolve_route;
mod root_guardian_route;
mod startup_policy;
mod transport_security;
mod unsafe_use_notice;
mod watch_route;

#[cfg(test)]
#[path = "remote_provider_test.rs"]
mod tests;

pub use actor_of_route::ActorOfRoute;
pub use address_match::AddressMatch;
pub use external_address_route::ExternalAddressRoute;
pub use merged_scope::MergedScope;
pub use path_text::PathText;
pub use resolve_route::ResolveRoute;
pub use root_guardian_route::RootGuardianRoute;
pub use startup_policy::StartupPolicy;
pub use transport_security::TransportSecurity;
pub use unsafe_use_notice::UnsafeUseNotice;
pub use watch_route::WatchRoute;
