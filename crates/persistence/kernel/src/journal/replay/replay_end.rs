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

//! How the end of a replay is known when nobody takes it.

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::{message::Message, sync::Arc};

use super::open_replays::OpenReplays;

/// Lets the filter of a replay in batches say which message ends the replay, before it sends it.
#[derive(Clone)]
pub(in crate::journal) struct ReplayEnd(Arc<dyn Fn(&Message) + Send + Sync>);

impl ReplayEnd {
  /// The filter is one of the actors that `open` refers to, so it does not keep `open` alive.
  pub(super) fn new(replay_id: u64, open: &Arc<OpenReplays>) -> Self {
    let open = Arc::downgrade(open);
    let tell = move |end: &Message| {
      if let Some(open) = open.upgrade() {
        open.ends_with(replay_id, end);
      }
    };
    Self(Arc::from(Box::new(tell) as Box<dyn Fn(&Message) + Send + Sync>))
  }

  pub(in crate::journal) fn is(&self, end: &Message) {
    (self.0)(end);
  }
}
