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

//! What becomes of a deployment.

use super::CreateRequest;

/// The answer of the daemon to a `DaemonMsgCreate`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateVerdict {
  /// Refused: the daemon takes no deployment in untrusted mode (`RemoteDaemon.scala:174-175`).
  Untrusted,
  /// Refused: the allow list does not have the class (`RemoteDaemon.scala:180-190`).
  ClassNotAllowed,
  /// Refused: the path is not below `/remote` (`RemoteDaemon.scala:274-275`).
  OtherPath,
  /// Refused: the daemon terminates (`RemoteDaemon.scala:272-273`).
  Terminating,
  /// The actor is created.
  Create,
}

impl CreateVerdict {
  /// Judges `request` in the order of Pekko (`RemoteDaemon.scala:173-193, 244-276`). `is_terminating` says
  /// that a termination hook has arrived.
  #[must_use]
  pub const fn of(request: CreateRequest, is_terminating: bool) -> Self {
    if request.is_untrusted {
      Self::Untrusted
    } else if !request.is_class_allowed {
      Self::ClassNotAllowed
    } else if !request.is_remote_path {
      Self::OtherPath
    } else if is_terminating {
      Self::Terminating
    } else {
      Self::Create
    }
  }
}
