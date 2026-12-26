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

//! Event adapter pipeline and persistent envelope serialization delegation.

mod event_adapter;
mod event_adapter_settings;
mod event_adapters;
mod event_adapters_error;
mod persistent_repr;
mod read_event_adapter;
mod write_event_adapter;

pub use event_adapter::EventAdapter;
pub use event_adapter_settings::EventAdapterSettings;
pub use event_adapters::EventAdapters;
pub use event_adapters_error::EventAdaptersError;
pub use persistent_repr::PersistentRepr;
pub use read_event_adapter::ReadEventAdapter;
pub use write_event_adapter::WriteEventAdapter;
