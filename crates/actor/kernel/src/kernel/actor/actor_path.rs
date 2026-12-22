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

//! Actor path value types.

#[cfg(test)]
mod actor_path_uid_pbt_test;

mod actor_path_impl;
mod element_name;
mod root_actor_path;

use self::actor_path_impl::PathNode;
use crate::kernel::sync::Arc;
pub(crate) use element_name::ElementName;
pub use root_actor_path::RootActorPath;

/// A concrete actor path made of a root address and its child element names.
///
/// A child path holds its parent path and its own name, as Pekko's
/// `ChildActorPath(parent, name)` does (`ActorPath.scala:356-357`), and
/// shares both with every clone: cloning a path or taking its parent copies
/// no name.
#[derive(Clone)]
pub struct ActorPath {
  node: Arc<PathNode>,
}
