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

//! What a typed actor records about its children for its whole life.

use alloc::{sync::Arc, vec::Vec};
use core::mem;

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef as ClassicActorRef, supervision::FailureCause};
use spin::Mutex;

use crate::internal::adapter::TypedChildren;

/// The children a typed actor watches, the failures it recorded for them,
/// and which of them are typed, shared by every incarnation of the actor.
///
/// Pekko keeps the watches in the actor's cell, which a restart does not
/// replace, and tells a typed child by the class of its actor
/// (`ActorAdapter.scala:244-265`), while the failures it records belong to
/// the `ActorAdapter` instance and end with it (`ActorAdapter.scala:272-277`).
/// A strategy given to a child when it was started reads these records, so
/// every incarnation shares them: a restart keeps the watches and the typed
/// children and forgets the failures.
#[derive(Clone)]
pub(crate) struct SupervisionRecords {
  pub(crate) watched_refs: Arc<Mutex<Vec<ClassicActorRef>>>,
  pub(crate) child_failures: Arc<Mutex<Vec<(ClassicActorRef, FailureCause)>>>,
  pub(crate) typed_children: Arc<Mutex<TypedChildren>>,
}

impl SupervisionRecords {
  /// The records of an actor that has started nothing yet.
  pub(crate) fn new() -> Self {
    Self {
      watched_refs: Arc::new(Mutex::new(Vec::new())),
      child_failures: Arc::new(Mutex::new(Vec::new())),
      typed_children: Arc::new(Mutex::new(TypedChildren::new())),
    }
  }

  /// Forgets the failures an earlier incarnation recorded, dropping them
  /// after the lock is released.
  pub(crate) fn forget_failures(&self) {
    let forgotten = mem::take(&mut *self.child_failures.lock());
    drop(forgotten);
  }
}
