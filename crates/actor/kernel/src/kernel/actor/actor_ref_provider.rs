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

//! The provider of the actor references of a system, and what stands around its
//! guardians (`ActorRefProvider.scala`).

mod actor_of_request;
mod actor_ref_provider_factory;
mod bubble_walker;
mod dead_letter_unwrapper;
mod guardian;
mod local_actor_ref_provider;
mod provider_trait;
mod stop_child;
mod system_guardian;
mod system_provider;

pub use actor_of_request::ActorOfRequest;
pub use actor_ref_provider_factory::ActorRefProviderFactory;
pub(crate) use bubble_walker::BubbleWalker;
pub use dead_letter_unwrapper::DeadLetterUnwrapper;
pub(crate) use guardian::Guardian;
pub use local_actor_ref_provider::LocalActorRefProvider;
pub use provider_trait::ActorRefProvider;
pub(crate) use stop_child::StopChild;
pub(crate) use system_guardian::SystemGuardian;
pub(crate) use system_provider::SystemProvider;
