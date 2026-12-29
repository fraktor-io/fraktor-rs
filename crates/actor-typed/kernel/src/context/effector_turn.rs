// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! The message that runs code of an aggregate inside its interceptors.

/// Starts the callback of a write, or the turn of a stashed message, inside an aggregate.
///
/// Only for `EventSourcedEffector` of `fraktor-persistence-typed-kernel`. No interceptor gets it as a message,
/// not even one of `Box<dyn Any + Send>`: it is not a command, and a transformer could not pass it on.
#[doc(hidden)]
pub struct EffectorTurn;
