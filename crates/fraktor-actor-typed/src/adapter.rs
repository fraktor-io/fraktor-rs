// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Adapters between typed and classic actors and actor systems.
//!
//! Mirrors Pekko's `org.apache.pekko.actor.typed.scaladsl.adapter` package
//! (`package.scala`, `PropsAdapter.scala`). The kernel is the classic layer
//! the typed actors run on, so typed and classic actors live in one system.
//! Scala adds the operations to the classic and typed types with implicit
//! classes; the port adds them with the extension traits of this module,
//! which a caller brings into scope with `use`.
//!
//! Pekko names the operations a classic context gains `watch`, `unwatch` and
//! `stop`, as the context's own; Rust resolves a method by its name before
//! its argument types, so [`ClassicActorContextOps`] names them
//! `watch_typed`, `unwatch_typed` and `stop_typed`.

use alloc::sync::Arc;

use crate::scheduler::Scheduler;

mod classic_actor_context_ops;
mod classic_actor_ref_ops;
mod classic_actor_system_ops;
mod props_adapter;
pub mod scheduler;
mod typed_actor_context_ops;
mod typed_actor_ref_ops;
mod typed_actor_system_ops;

pub use classic_actor_context_ops::ClassicActorContextOps;
pub use classic_actor_ref_ops::ClassicActorRefOps;
pub use classic_actor_system_ops::ClassicActorSystemOps;
pub use props_adapter::PropsAdapter;
pub use typed_actor_context_ops::TypedActorContextOps;
pub use typed_actor_ref_ops::TypedActorRefOps;
pub use typed_actor_system_ops::TypedActorSystemOps;

/// Adapts a classic scheduler to the typed scheduling API.
///
/// Mirrors `ClassicSchedulerOps` in Pekko's `scaladsl/adapter/package.scala`.
pub trait ClassicSchedulerOps {
  /// Returns a typed view of the same scheduler.
  fn to_typed(&self) -> Arc<dyn Scheduler>;
}
