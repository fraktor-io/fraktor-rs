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

//! The names of selectors, registrations, requests and accepted sockets.

mod accepted_id;
mod channel_key;
mod operation_id;
mod selector_id;

pub use accepted_id::AcceptedId;
pub use channel_key::ChannelKey;
pub use operation_id::OperationId;
pub use selector_id::SelectorId;
