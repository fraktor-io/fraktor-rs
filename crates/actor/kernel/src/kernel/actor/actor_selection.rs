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
mod actor_selection_impl;
mod actor_selection_message;
mod invalid_selection_element_error;
#[cfg(feature = "blocking-api")]
mod resolve_one_error;
#[cfg(feature = "blocking-api")]
mod resolve_one_future;
mod select_child_pattern;
mod selection_path_element;
mod selection_walk;

use self::actor_selection_impl::ActorSelectionInner;
use crate::kernel::sync::Arc;
#[cfg(feature = "blocking-api")]
pub use actor_not_found::ActorNotFound;
pub use actor_selection_message::ActorSelectionMessage;
pub use invalid_selection_element_error::InvalidSelectionElementError;
#[cfg(feature = "blocking-api")]
pub use resolve_one_error::ResolveOneError;
#[cfg(feature = "blocking-api")]
pub use resolve_one_future::ResolveOneFuture;
pub use select_child_pattern::SelectChildPattern;
pub use selection_path_element::SelectionPathElement;

/// An address that names its target by path.
///
/// Mirrors `org.apache.pekko.actor.ActorSelection` for the local scope of
/// this port. The selection never borrows the executor, which is what makes
/// it safe to use from inside an actor's `receive`, and it keeps the
/// selection `Send`.
///
/// When `tell` is called, the selection walks the shared `ActorTree` on the
/// sender's thread, mirroring Pekko's `deliverSelection`: exact names use
/// `get_single_child` (cell children first, then function references),
/// wildcard patterns (`*` and `?`) match cell children only, and `..` steps to
/// the parent. Any unresolved branch when `wildcard_fan_out` is false is
/// posted to the shard boundary so the dead letter rules route it with an
/// empty reference for that path as the recipient.
pub struct ActorSelection {
  inner: Arc<ActorSelectionInner>,
}
