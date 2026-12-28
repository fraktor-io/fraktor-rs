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

//! Request message handled by the key cabinet actor.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::Keys;

/// Asks the key cabinet for `whose_keys` and sends [`Keys`] to `reply_to`.
#[derive(Clone, Debug)]
pub struct GetKeys {
  /// Name of the person whose keys are requested.
  pub whose_keys: String,
  /// Destination for the retrieved [`Keys`].
  pub reply_to: ActorRef<Keys>,
}
