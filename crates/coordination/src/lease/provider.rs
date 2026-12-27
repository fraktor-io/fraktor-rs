// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The extension that makes each lease once.

mod lease_key;
mod lease_provider;
mod lease_provider_error;
mod lease_provider_extension;
mod slot;

pub use lease_provider::LeaseProvider;
pub use lease_provider_error::LeaseProviderError;
pub use lease_provider_extension::LeaseProviderExtension;
