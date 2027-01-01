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

//! Values of the user that wait in the Classic persistence kernel when a persistent actor or a journal
//! lets them go, and that panic when they are dropped (#3947).

mod child_process;
mod child_process_test;
mod direct_call;
mod held_journal;
mod member;
mod notes;
mod place;
mod plugins;
mod replay;
mod stage;
