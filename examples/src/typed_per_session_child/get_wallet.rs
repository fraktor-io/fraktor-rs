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

//! Request message handled by the drawer actor.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::Wallet;

/// Asks the drawer for `whose_wallet` and sends a [`Wallet`] to `reply_to`.
#[derive(Clone, Debug)]
pub struct GetWallet {
  /// Name of the person whose wallet is requested.
  pub whose_wallet: String,
  /// Destination for the retrieved [`Wallet`].
  pub reply_to: ActorRef<Wallet>,
}
