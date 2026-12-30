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

//! The request to start a worker for a command.

use alloc::boxed::Box;
use core::fmt;

use super::{ChannelRegistry, HasFailureMessage};
use crate::kernel::{
  actor::{actor_ref::ActorRef, Props},
  message::Message,
  sync::Arc,
};

type ChildProps = dyn Fn(&ChannelRegistry) -> Props + Send + Sync;

/// Asks a [`SelectionHandler`](super::SelectionHandler) to start a worker for a command.
///
/// Mirrors `SelectionHandler.WorkerForCommand`.
#[derive(Clone)]
pub struct WorkerForCommand {
  api_command: Arc<dyn HasFailureMessage>,
  commander: ActorRef,
  child_props: Arc<ChildProps>,
}

impl WorkerForCommand {
  /// Asks for the worker that `child_props` describes, for a command of `commander`.
  #[must_use]
  pub fn new<C, P>(api_command: C, commander: ActorRef, child_props: P) -> Self
  where
    C: HasFailureMessage + 'static,
    P: Fn(&ChannelRegistry) -> Props + Send + Sync + 'static,
  {
    Self {
      api_command: Arc::from(Box::new(api_command) as Box<dyn HasFailureMessage>),
      commander,
      child_props: Arc::from(Box::new(child_props) as Box<ChildProps>),
    }
  }

  pub(super) const fn commander(&self) -> &ActorRef {
    &self.commander
  }

  pub(super) fn failure_message(&self) -> Message {
    self.api_command.failure_message()
  }

  pub(super) fn child_props(&self, registry: &ChannelRegistry) -> Props {
    (self.child_props)(registry)
  }
}

impl fmt::Debug for WorkerForCommand {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "WorkerForCommand({:?},{})", self.api_command, self.commander)
  }
}
