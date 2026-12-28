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

//! User-facing typed persistence bundle. It connects the storage plugins of `fraktor-persistence` with
//! the event sourced behaviors of [`fraktor_persistence_typed_kernel`] (#3427).
//!
//! The features `std`, `config` and `tokio` turn on the features of the same name in
//! `fraktor-persistence`.

#![cfg_attr(not(feature = "std"), no_std)]
#![deny(
  clippy::doc_markdown,
  clippy::empty_docs,
  clippy::doc_lazy_continuation,
  clippy::suspicious_doc_comments,
  clippy::needless_doctest_main
)]

mod persistence_typed_bundle;

pub use persistence_typed_bundle::PersistenceTypedBundle;
