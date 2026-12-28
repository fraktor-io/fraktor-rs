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

//! Pure selection rule for resolving an actor's dispatcher from deployment,
//! `Props`, and parent inheritance (`..`).

use super::DispatcherRef;

/// Which source supplies the effective dispatcher for an actor creation,
/// mirroring `LocalActorRefProvider.actorOf` (`ActorRefProvider.scala:686-709`)
/// and `LocalActorRefProvider.guardian` (`ActorRefProvider.scala:574`).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum DispatcherSelection {
  /// Override with the explicit dispatcher from the deployment section.
  FromDeploy,
  /// Inherit the parent actor's resolved dispatcher (`..`).
  FromParent,
  /// Keep the dispatcher named in `Props`.
  FromProps,
  /// Fall back to `pekko.actor.default-dispatcher` (user guardian with `..`).
  UseDefault,
}

impl DispatcherSelection {
  /// Decides which source supplies a non-router actor's dispatcher, matching
  /// `ActorRefProvider.scala:692-709`.
  #[must_use]
  pub const fn resolve_for_actor(has_deploy: bool, deploy: DispatcherRef, props: DispatcherRef) -> Self {
    if has_deploy {
      match deploy {
        | DispatcherRef::NotGiven => Self::FromProps,
        | DispatcherRef::SameAsParent => Self::FromParent,
        | DispatcherRef::Default | DispatcherRef::Internal | DispatcherRef::BlockingIo | DispatcherRef::Custom => {
          Self::FromDeploy
        },
      }
    } else if matches!(props, DispatcherRef::SameAsParent) {
      Self::FromParent
    } else {
      Self::FromProps
    }
  }

  /// Decides which source supplies a user-provided `/user` guardian's
  /// dispatcher, matching `ActorRefProvider.scala:574`.
  #[must_use]
  pub const fn resolve_for_user_guardian(props: DispatcherRef) -> Self {
    if matches!(props, DispatcherRef::SameAsParent) {
      Self::UseDefault
    } else {
      Self::FromProps
    }
  }
}
