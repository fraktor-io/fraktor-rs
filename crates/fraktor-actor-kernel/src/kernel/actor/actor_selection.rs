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

//! Actor selections: looking actors up by path, and resolving a selection
//! to one actor reference.
//!
//! Mirrors the types of `org.apache.pekko.actor.ActorSelection`
//! (`ActorSelection.scala`).

#[cfg(feature = "blocking-api")]
mod actor_not_found;
mod actor_selection_value;
#[cfg(feature = "blocking-api")]
mod resolve_one_error;
#[cfg(feature = "blocking-api")]
mod resolve_one_future;

#[cfg(feature = "blocking-api")]
pub use actor_not_found::ActorNotFound;
pub use actor_selection_value::ActorSelection;
pub(crate) use actor_selection_value::ActorSelectionMessage;
#[cfg(feature = "blocking-api")]
pub use resolve_one_error::ResolveOneError;
#[cfg(feature = "blocking-api")]
pub use resolve_one_future::ResolveOneFuture;
