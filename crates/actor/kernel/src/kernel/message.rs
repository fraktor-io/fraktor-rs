// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2013-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Messages and envelopes that travel between actors.

mod auto_received_kind;
mod envelope;
mod message_envelope;
mod message_kind;
mod message_value;

pub(crate) use auto_received_kind::AutoReceivedKind;
pub use envelope::Envelope;
pub use message_envelope::MessageEnvelope;
pub(crate) use message_kind::MessageKind;
pub use message_value::Message;
