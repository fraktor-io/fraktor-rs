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

//! Which provider makes a new actor.

use super::MergedScope;

/// The place of a new actor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActorOfRoute {
  /// The local provider makes it.
  Local,
  /// The local provider makes it, because remote deployment is off. The log tells so.
  LocalWithNotice,
  /// The other system makes it.
  Remote,
  /// The props allow no other system than this one, and the deployment names one.
  Refused,
}

impl ActorOfRoute {
  /// Finds the place (`RemoteActorRefProvider.scala:430, 485-520`).
  ///
  /// `is_system_actor` is `systemService`, `allows_unsafe_use` stands for `hasClusterOrUseUnsafe`, and `is_permitted` for `shouldCreateRemoteActorRef`.
  #[must_use]
  pub const fn decide(
    is_system_actor: bool,
    scope: MergedScope,
    is_local_only: bool,
    allows_unsafe_use: bool,
    is_permitted: bool,
  ) -> Self {
    if is_system_actor {
      return Self::Local;
    }
    match scope {
      | MergedScope::NotRemote | MergedScope::RemoteHere => Self::Local,
      | MergedScope::RemoteElsewhere => {
        if is_local_only {
          Self::Refused
        } else if allows_unsafe_use && is_permitted {
          Self::Remote
        } else {
          Self::LocalWithNotice
        }
      },
    }
  }
}
