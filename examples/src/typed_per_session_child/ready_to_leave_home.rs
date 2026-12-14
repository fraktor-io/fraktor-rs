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

//! Completion reply sent by a per-session child actor.

use super::{Keys, Wallet};

/// Reply indicating `who` has collected both [`Keys`] and [`Wallet`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadyToLeaveHome {
  /// Person who is ready to leave home.
  pub who: String,
  /// Keys retrieved from the key cabinet.
  pub keys: Keys,
  /// Wallet retrieved from the drawer.
  pub wallet: Wallet,
}
