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

//! A parent that creates one child for each way of choosing a dispatcher.

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props},
  dispatch::DEFAULT_DISPATCHER_ID,
  message::Message,
};

use super::{report_worker, Worker, WorkerReport, NAMED_DISPATCHER};

/// Creates three children in `pre_start` and passes each `WorkerReport` on to
/// them after reporting its own thread.
#[derive(Default)]
pub struct Parent {
  children: Vec<ActorRef>,
}

impl Actor for Parent {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let recipes = [
      (Props::new(|| Worker::new("implicit-default")), "implicit-default"),
      (Props::new(|| Worker::new("explicit-default")).with_dispatcher(DEFAULT_DISPATCHER_ID), "explicit-default"),
      (Props::new(|| Worker::new("from-config")).with_dispatcher(NAMED_DISPATCHER), "from-config"),
    ];
    for (props, name) in recipes {
      let child = ctx.actor_of(props, name).map_err(|err| ActorError::message(format!("{name}: {err:?}")))?;
      self.children.push(child);
    }
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(report) = message.downcast_ref::<WorkerReport>() else {
      ctx.unhandled(message);
      return Ok(());
    };
    report_worker(report, "parent");
    for child in &self.children {
      child.tell(report.clone(), ctx.self_ref());
    }
    Ok(())
  }
}
