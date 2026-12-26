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

//! The request to create an actor on another node.

use alloc::string::String;

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, deploy::Deploy};

use super::RemoteProps;

/// Asks the remote system daemon of a node to create an actor (`RemoteDaemon.scala:59-64`).
#[derive(Clone)]
pub struct DaemonMsgCreate {
  props: RemoteProps,
  deploy: Deploy,
  path: String,
  supervisor: ActorRef,
}

impl DaemonMsgCreate {
  /// Asks for the actor of `props` at `path`, supervised by `supervisor`.
  #[must_use]
  pub fn new(props: RemoteProps, deploy: Deploy, path: impl Into<String>, supervisor: ActorRef) -> Self {
    Self { props, deploy, path: path.into(), supervisor }
  }

  /// The recipe of the actor.
  #[must_use]
  pub const fn props(&self) -> &RemoteProps {
    &self.props
  }

  /// The deployment that the sender looked up for the path.
  #[must_use]
  pub const fn deploy(&self) -> &Deploy {
    &self.deploy
  }

  /// The path of the actor on the node that creates it.
  #[must_use]
  pub fn path(&self) -> &str {
    &self.path
  }

  /// The parent of the actor.
  #[must_use]
  pub const fn supervisor(&self) -> &ActorRef {
    &self.supervisor
  }
}
