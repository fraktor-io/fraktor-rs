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

//! Sans-IO remote watcher and remote death-watch coordinator
//! (`RemoteWatcher.scala`, `RemoteDeathWatchSpec.scala`).

mod actor_ref_id;
mod death_watch_event;
mod remote_death_watch;
mod remote_watcher_state;
mod watch_command;
mod watcher_effect;
mod watcher_stats;

pub use actor_ref_id::RemoteActorRefId;
pub use death_watch_event::DeathWatchEvent;
pub use remote_death_watch::RemoteDeathWatch;
pub use remote_watcher_state::RemoteWatcher;
pub use watch_command::WatchCommand;
pub use watcher_effect::WatcherEffect;
pub use watcher_stats::WatcherStats;
