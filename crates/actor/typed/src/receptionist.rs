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

//! Typed service registration and discovery.

mod command;
mod command_kind;
mod deregistered;
pub(crate) mod erased;
mod id;
mod listing;
mod receptionist_value;
mod registered;
mod service_key;
mod service_key_id;
mod setup;

pub use command::ReceptionistCommand;
pub(crate) use command_kind::CommandKind;
pub use deregistered::Deregistered;
pub use listing::Listing;
pub use receptionist_value::Receptionist;
pub use registered::Registered;
pub use service_key::ServiceKey;
pub use service_key_id::ServiceKeyId;
pub use setup::ReceptionistSetup;
