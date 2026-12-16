// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The props of a typed actor: the choices about its deployment.

mod actor_tags;
mod dispatcher_selector;
mod mailbox_selector;
mod props_entry;
mod props_entry_kind;
mod props_lookup;
mod props_value;

pub use actor_tags::ActorTags;
pub use dispatcher_selector::DispatcherSelector;
pub use mailbox_selector::MailboxSelector;
pub use props_entry::PropsEntry;
pub use props_entry_kind::PropsEntryKind;
pub use props_lookup::PropsLookup;
pub use props_value::Props;
