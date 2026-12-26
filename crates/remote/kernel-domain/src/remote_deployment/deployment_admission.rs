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

//! Whether the class of a remote deployment may be created.

/// The judgment on the actor class of a remote deployment.
///
/// It is made before anything that the peer enclosed is read: the arguments name their own
/// serializers (`DaemonMsgCreateSerializer.scala:184-191`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeploymentAdmission {
  /// The class may be created.
  Admitted,
  /// No factory has the name, as when `DynamicAccess.getClassFor` fails (`:184`).
  NotRegistered,
  /// The allow list is enabled and does not have the name (`RemoteDaemon.scala:312-314`).
  NotAllowed,
}

impl DeploymentAdmission {
  /// Judges a class. One that is missing is reported as missing, also when it is not listed.
  #[must_use]
  pub const fn decide(is_registered: bool, is_allow_list_enabled: bool, is_listed: bool) -> Self {
    if !is_registered {
      Self::NotRegistered
    } else if is_allow_list_enabled && !is_listed {
      Self::NotAllowed
    } else {
      Self::Admitted
    }
  }
}
