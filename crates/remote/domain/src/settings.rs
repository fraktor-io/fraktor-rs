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

//! Limits that Artery sets for its settings (`ArterySettings.scala:49-296`), and the names in those of its TLS
//! engines (`ConfigSSLEngineProvider.scala:65-77`).

mod cipher_suite_choice;
mod random_source;
mod setting_bound;
mod setting_name;
mod tls_protocol;

#[cfg(test)]
#[path = "settings_test.rs"]
mod tests;

pub use cipher_suite_choice::CipherSuiteChoice;
pub use random_source::RandomSource;
pub use setting_bound::SettingBound;
pub use setting_name::SettingName;
pub use tls_protocol::TlsProtocol;
