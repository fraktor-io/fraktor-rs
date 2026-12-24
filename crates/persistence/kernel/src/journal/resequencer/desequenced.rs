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

//! A response that may have overtaken earlier ones.

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};

/// The response `number` of a journal (`AsyncWriteJournal.scala:597-598`).
#[derive(Clone)]
pub(in crate::journal) struct Desequenced {
  pub(in crate::journal) message: Message,
  pub(in crate::journal) number: u64,
  pub(in crate::journal) target: ActorRef,
  pub(in crate::journal) sender: ActorRef,
}

impl Desequenced {
  pub(in crate::journal) fn send(self) {
    self.target.tell(self.message, self.sender);
  }
}
