// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Question of the price desk (`Asking` of `#ask-actor`).

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::Price;

/// Asks for the price of an item.
#[derive(Clone, Debug)]
pub struct Quote {
  /// The item to look up.
  pub item: String,
  /// The address that takes the [`Price`].
  pub reply_to: ActorRef<Price>,
}
