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

//! Watch tables owned directly by one `FunctionRef`.

use alloc::vec::Vec;
use core::mem;

use crate::kernel::{actor::actor_ref::ActorRef, executor::SharedTables};

/// Watches and watchers extracted when a `FunctionRef` stops:
/// `(watching, outside_watching, watched_by)`.
pub(super) type FunctionStopWatches = (Vec<ActorRef>, Vec<ActorRef>, Vec<(ActorRef, ActorRef)>);

/// Mutable watch state owned by one [`super::FunctionRefState`].
///
/// Mirrors Pekko's `FunctionRef` fields (`watching` and `watchedBy` in
/// `ActorRef.scala:889-928`) together with any outside watches registered via
/// `ActorSystem::watch`.
pub(super) struct FunctionWatchState {
  /// `true` until `FunctionRef.stop` atomically claims termination (`Take`).
  pub(super) live: bool,
  /// Targets watched through `FunctionRef::watch`.
  pub(super) watching: Vec<ActorRef>,
  /// Whether this reference watches itself through `FunctionRef::watch`. Pekko
  /// keeps it in `watching` like any other target (`ActorRef.scala:1038-1047`).
  /// Its own handle in here would be an `Arc` cycle.
  pub(super) watching_self: bool,
  /// Targets watched through `ActorSystem::watch` on this reference.
  pub(super) outside_watching: Vec<ActorRef>,
  /// `(watchee, watcher)` pairs watching this reference.
  pub(super) watched_by: Vec<(ActorRef, ActorRef)>,
}

impl FunctionWatchState {
  pub(super) fn new() -> Self {
    Self {
      live: true,
      watching: Vec::new(),
      watching_self: false,
      outside_watching: Vec::new(),
      watched_by: Vec::new(),
    }
  }

  /// Returns whether `FunctionRef::watch` watches `target`, which `is_self`
  /// says to be this reference.
  pub(super) fn is_watching(&self, target: &ActorRef, is_self: bool) -> bool {
    if is_self {
      self.watching_self
    } else {
      self.watching.iter().any(|watched| SharedTables::same_watch_target(watched, target))
    }
  }

  /// Atomically marks this function reference stopped and extracts every watch
  /// and watcher so the caller releases and notifies them outside the lock.
  pub(super) fn take_on_stop(&mut self) -> Option<FunctionStopWatches> {
    if !self.live {
      return None;
    }
    self.live = false;
    self.watching_self = false;
    Some((mem::take(&mut self.watching), mem::take(&mut self.outside_watching), mem::take(&mut self.watched_by)))
  }
}
