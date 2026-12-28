// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Quote request sent to a hotel actor.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::Quote;

/// Requests a room quote from a hotel actor.
#[derive(Clone, Debug)]
pub struct RequestQuote {
  /// Destination for the hotel's [`Quote`] reply.
  pub reply_to: ActorRef<Quote>,
}
