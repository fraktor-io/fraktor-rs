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

//! Cleanup of the supervisor's child references for remote deployments.

mod watch_remote_deployment;

use alloc::collections::{btree_map::Entry, BTreeMap};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    dispatch_settings::{MailboxRequirement, MailboxSemantics},
    supervision::ActorError,
    Actor, ActorContext, Terminated,
  },
  message::Message,
};
pub use watch_remote_deployment::WatchRemoteDeployment;

use crate::kernel::remote_watcher::RemoteActorRefId;

/// Watches remotely deployed children on behalf of their supervisors
/// (`RemoteDeploymentWatcher.scala:37-54`).
#[derive(Default)]
pub struct RemoteDeploymentWatcher {
  supervisors: BTreeMap<RemoteActorRefId, ActorRef>,
}

impl Actor for RemoteDeploymentWatcher {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxSemantics::Unbounded.into())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(watch) = message.downcast_ref::<WatchRemoteDeployment>() {
      self.supervisors.insert((&watch.actor).into(), watch.supervisor.clone());
      context.watch(&watch.actor)?;
    } else if let Some(event) = message.downcast_ref::<Terminated>() {
      if let Entry::Occupied(entry) = self.supervisors.entry(event.target().into()) {
        entry.get().send_death_watch_notification(
          event.target(),
          event.existence_confirmed(),
          event.address_terminated(),
        );
        entry.remove();
      }
    } else {
      context.unhandled(message);
    }
    Ok(())
  }
}
