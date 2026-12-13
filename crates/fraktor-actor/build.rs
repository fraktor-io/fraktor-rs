// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The build script the `links` key in Cargo.toml needs. That key makes Cargo
//! refuse two crates that would both define the execution host symbol
//! (design §2.8, #999). The embedded linker script of `library_extension!` is
//! written by the build script of `fraktor-actor-kernel`, which declares the
//! slice (#950).

fn main() {
  println!("cargo:rerun-if-changed=build.rs");
}
