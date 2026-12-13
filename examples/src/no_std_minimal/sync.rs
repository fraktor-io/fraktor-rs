// SPDX-License-Identifier: Apache-2.0

#[cfg(target_has_atomic = "ptr")]
use alloc::sync::Arc as InnerArc;
#[cfg(not(target_has_atomic = "ptr"))]
use portable_atomic_util::Arc as InnerArc;

pub(super) type Arc<T> = InnerArc<T>;
