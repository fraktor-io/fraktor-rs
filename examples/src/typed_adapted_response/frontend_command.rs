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

//! The frontend's protocol in the typed `message_adapter` example.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::BackendResponse;

/// A command the frontend handles.
pub enum FrontendCommand {
  /// Translate `site` and send the result to `reply_to`.
  Translate {
    /// The site to translate.
    site: String,
    /// Where the translated site goes.
    reply_to: ActorRef<String>,
  },
  /// A backend report, wrapped by the frontend's message adapter.
  BackendResponse(BackendResponse),
}
