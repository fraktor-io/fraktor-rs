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

//! Durable state store plugin SPI and the records and errors it exchanges.

mod durable_state_error;
mod durable_state_record;
mod durable_state_store_port;

pub use durable_state_error::DurableStateError;
pub use durable_state_record::DurableStateRecord;
pub use durable_state_store_port::DurableStateStorePort;
