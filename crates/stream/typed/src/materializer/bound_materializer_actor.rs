// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Child/system actor that shuts down a bound [`StreamMaterializer`] in `post_stop`
//! (`Materializer.scala:200-231`, `ActorGraphInterpreter.scala:1074-1079`).

use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, Ordering};

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext},
  message::Message,
};
use fraktor_stream_kernel::kernel::materializer::StreamMaterializer;

/// Internal lifecycle sentinel actor whose `post_stop` shuts down the bound materializer once.
pub(super) struct BoundMaterializerActor {
  materializer: Arc<StreamMaterializer>,
  stopped: Arc<AtomicBool>,
}

impl BoundMaterializerActor {
  pub(super) const fn new(materializer: Arc<StreamMaterializer>, stopped: Arc<AtomicBool>) -> Self {
    Self { materializer, stopped }
  }
}

impl Actor for BoundMaterializerActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    if !self.stopped.swap(true, Ordering::AcqRel) {
      self.materializer.shutdown();
    }
    Ok(())
  }
}
