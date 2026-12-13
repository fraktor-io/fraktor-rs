// SPDX-License-Identifier: Apache-2.0

//! The order between lock levels.

use crate::level::Level;

/// `Self` may be taken while a lock at level `A` is held.
///
/// [`lock_order!`](crate::lock_order) implements it along a declared chain,
/// and for every later level of the chain, so the order is transitive. No
/// level is after itself, which is what makes taking the same lock twice, or
/// two locks of one level, fail to compile.
pub trait LockAfter<A: Level>: Level {}
