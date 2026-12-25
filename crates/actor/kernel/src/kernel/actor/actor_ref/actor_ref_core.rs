// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What all clones of one handle share.

use super::{ActorRefIdentity, Endpoint};

/// What all clones of one handle share: which actor it names and where its
/// messages go.
///
/// It lies behind the one `Arc` of an [`ActorRef`](super::ActorRef), so a
/// clone of a handle counts once, whatever the handle holds. It is not `Clone`,
/// so that no handle leaves the core that its clones and weak handles share.
pub(crate) struct ActorRefCore {
  pub(super) identity: ActorRefIdentity,
  pub(super) endpoint: Endpoint,
}
