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

//! Resolved runtime handles and settings for one incarnation of an `EventSourcedEffector`
//! (`BehaviorSetup.scala`).

use alloc::{format, string::ToString, sync::Arc};
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef as ClassicActorRef, supervision::ActorError};
use fraktor_actor_typed::{adapter::typed::TypedActorContextOps, context::ActorContext};
use fraktor_persistence_domain::event_sourcing::RetentionCriteria;
use fraktor_persistence_kernel::extension::Persistence;

use crate::{
  internal::{IncarnationReplyForwarder, SnapshotAfterPersist, WriterIdentity},
  EffectorError, EventSourcedEffectorConfig,
};

/// Holds the shared `/system` plugin actors, recovery permitter, settings, and writer identity
/// resolved for one incarnation of the aggregate (`BehaviorSetup.scala:55-138`).
pub(crate) struct BehaviorSetup<S, E> {
  pub(crate) config: Arc<EventSourcedEffectorConfig<S, E>>,
  pub(crate) writer: WriterIdentity,
  pub(crate) self_classic: ClassicActorRef,
  pub(crate) reply_forwarder: ClassicActorRef,
  pub(crate) recovery_permitter: ClassicActorRef,
  pub(crate) journal: ClassicActorRef,
  pub(crate) snapshot_store: ClassicActorRef,
  pub(crate) snapshot_is_optional: bool,
  pub(crate) only_one_snapshot: bool,
  pub(crate) recovery_event_timeout: Duration,
}

impl<S, E> BehaviorSetup<S, E> {
  /// Resolves the shared `/system` plugin actors and `/system/recoveryPermitter` from the
  /// `Persistence` extension, and validates `snapshot-is-optional` against `delete_events_on_snapshot`
  /// (`BehaviorSetup.scala:81-137`).
  pub(crate) fn resolve<M: 'static>(
    ctx: &mut dyn ActorContext<M>,
    config: Arc<EventSourcedEffectorConfig<S, E>>,
  ) -> Result<Self, ActorError> {
    let journal_id = config.persistence.journal_plugin_id.as_ref().map_or("", |id| id.as_str());
    let snapshot_id = config.persistence.snapshot_plugin_id.as_ref().map_or("", |id| id.as_str());
    let resolved = ctx
      .to_classic(|classic| {
        let system = classic.system();
        let persistence = Persistence::get(&system)?;
        let recovery_permitter = persistence.recovery_permitter();
        let journal = persistence.journal_for(journal_id)?;
        let snapshot_store = persistence.snapshot_store_for(snapshot_id)?;
        let journal_settings = persistence.journal_settings_for(journal_id)?;
        let snapshot_settings = persistence.snapshot_store_settings_for(snapshot_id)?;
        Ok::<_, ActorError>((
          classic.self_ref(),
          system.uid(),
          recovery_permitter,
          journal,
          snapshot_store,
          snapshot_settings.snapshot_is_optional(),
          snapshot_settings.only_one_snapshot(),
          journal_settings.recovery_event_timeout(),
        ))
      })
      .ok_or_else(|| ActorError::message("EventSourcedEffector requires a running actor system"))??;

    let (
      self_classic,
      system_uid,
      recovery_permitter,
      journal,
      snapshot_store,
      snapshot_is_optional,
      only_one_snapshot,
      recovery_event_timeout,
    ) = resolved;

    if snapshot_is_optional
      && matches!(
        config.persistence.retention,
        RetentionCriteria::SnapshotEvery { delete_events_on_snapshot: true, .. }
      )
    {
      return Err(
        EffectorError::InvalidConfiguration(
          "Retention criteria with delete events can't be used together with snapshot-is-optional=true. That can \
           result in wrong recovered state if snapshot load fails."
            .to_string(),
        )
        .into(),
      );
    }

    if only_one_snapshot {
      if let RetentionCriteria::SnapshotEvery { keep_n_snapshots, .. } = config.persistence.retention {
        if keep_n_snapshots > 1 {
          ctx.log().warn(
            "Retention has been defined with keep_n_snapshots > 1, but the snapshot store only keeps one snapshot.",
          );
        }
      }
    }

    let writer = WriterIdentity::new(&config.writer_id, system_uid, ctx.self_ref().uid());
    let forwarder_name = format!("persistence-reply-{}", writer.instance_id);
    let reply_forwarder = ctx
      .to_classic(|classic| {
        classic
          .system()
          .system_actor_of(
            IncarnationReplyForwarder::props(self_classic.clone(), writer.instance_id),
            forwarder_name.as_str(),
          )
          .map_err(ActorError::from)
      })
      .ok_or_else(|| ActorError::message("EventSourcedEffector requires a running actor system"))??;
    Ok(Self {
      config,
      writer,
      self_classic,
      reply_forwarder,
      recovery_permitter,
      journal,
      snapshot_store,
      snapshot_is_optional,
      only_one_snapshot,
      recovery_event_timeout,
    })
  }

  /// Determines whether a snapshot should follow persisting `event` at `sequence_nr`
  /// (`BehaviorSetup.scala:189-200`).
  pub(crate) fn should_snapshot(&self, state: &S, event: &E, sequence_nr: u64) -> SnapshotAfterPersist {
    let custom = (self.config.snapshot_when)(state, event, sequence_nr);
    match self.config.persistence.retention {
      | RetentionCriteria::Disabled => {
        if custom {
          SnapshotAfterPersist::SnapshotWithoutRetention
        } else {
          SnapshotAfterPersist::NoSnapshot
        }
      },
      | criteria => {
        if criteria.snapshot_when(sequence_nr) {
          SnapshotAfterPersist::SnapshotWithRetention
        } else if custom {
          SnapshotAfterPersist::SnapshotWithoutRetention
        } else {
          SnapshotAfterPersist::NoSnapshot
        }
      },
    }
  }
}
