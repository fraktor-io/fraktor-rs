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

//! The session's single reply.

use super::{Keys, Wallet};

/// Both items collected for the same departure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadyToLeaveHome {
  /// Person leaving home.
  pub who: String,
  /// Keys returned by the cabinet.
  pub keys: Keys,
  /// Wallet returned by the drawer.
  pub wallet: Wallet,
}
