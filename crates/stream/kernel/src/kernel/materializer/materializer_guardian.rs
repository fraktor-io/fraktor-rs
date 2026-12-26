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

//! Guardian actor `/system/Materializers` parenting system-level `StreamSupervisor` actors
//! (`MaterializerGuardian.scala:32-85`).

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext},
  message::Message,
};
use portable_atomic::AtomicBool;

use super::{
  MaterializerPromise, MaterializerStarted, StartMaterializer, StartMaterializerWithAttributes, StreamMaterializer,
  SystemMaterializerError,
};
use crate::kernel::{attributes::Attributes, stage_actor::StreamSupervisor, sync::Arc};

/// Guardian actor `/system/Materializers` that parents the default and additional system-level
/// [`StreamSupervisor`] actors.
///
/// Runs on `INTERNAL_DISPATCHER_ID` (`SystemMaterializer.scala:65-71`) so default dispatcher
/// starvation cannot block materializer lifecycle management. Where threads run that dispatcher,
/// the guardian starts every supervisor itself: the default one before its first message, and one
/// for each [`StartMaterializer`] or [`StartMaterializerWithAttributes`]. Elsewhere it is only
/// their parent, and
/// [`SystemMaterializer`](super::SystemMaterializer) attaches them.
pub(crate) struct MaterializerGuardian {
  default_attributes: Attributes,
  system_materializer: Option<Arc<MaterializerPromise>>,
}

impl MaterializerGuardian {
  /// A guardian that starts the default materializer and completes `system_materializer` with it,
  /// when there is such a promise.
  pub(crate) const fn new(
    default_attributes: Attributes,
    system_materializer: Option<Arc<MaterializerPromise>>,
  ) -> Self {
    Self { default_attributes, system_materializer }
  }

  fn start_materializer(
    context: &mut ActorContext<'_>,
    attributes: Attributes,
  ) -> Result<StreamMaterializer, SystemMaterializerError> {
    let supervisor = StreamSupervisor::start_in_context(context, &attributes, Arc::new(AtomicBool::new(false)))?;
    Ok(StreamMaterializer::from_attributes(attributes).with_supervisor(&supervisor))
  }
}

impl Actor for MaterializerGuardian {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(system_materializer) = self.system_materializer.take() {
      system_materializer.complete(Self::start_materializer(context, self.default_attributes.clone()));
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let attributes = if message.downcast_ref::<StartMaterializer>().is_some() {
      self.default_attributes.clone()
    } else if let Some(start) = message.downcast_ref::<StartMaterializerWithAttributes>() {
      self.default_attributes.clone().and(&start.attributes)
    } else {
      context.unhandled(message);
      return Ok(());
    };
    let started = Self::start_materializer(context, attributes);
    let sender = context.sender();
    context.tell(&sender, MaterializerStarted(started));
    Ok(())
  }
}
