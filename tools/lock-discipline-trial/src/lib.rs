// SPDX-License-Identifier: Apache-2.0

//! Prototypes for the kernel's lock re-entry: a lock that the same execution
//! context takes again, which a spin lock answers by spinning forever.
//!
//! - [`OwnerRecord`] and [`OwnerCheckedLock`] (#1294) remember which context holds a port lock, and
//!   turn a second acquisition by that context into a panic that names the lock, instead of a hang.
//! - [`Key`], [`KeyedCell`] and [`lock_order!`] (#1293) make taking a lock require a key that the
//!   held lock borrows, so the same lock twice and a lock against the declared order fail to
//!   compile.
//!
//! Nothing here is used by the product. The design and the measurements are
//! in `docs/design/issue-1286-1293-1294-lock-reentry.md`.

#![no_std]

extern crate alloc;

mod checked_cell;
mod context;
mod key;
mod keyed_cell;
mod level;
mod lock_after;
mod owner_checked_lock;
mod owner_checked_lock_factory;
mod owner_record;
mod root_key;
mod spin_raw_lock;
mod unlocked;

pub use checked_cell::CheckedCell;
pub use context::host_context;
pub use key::Key;
pub use keyed_cell::KeyedCell;
pub use level::Level;
pub use lock_after::LockAfter;
pub use owner_checked_lock::OwnerCheckedLock;
pub use owner_checked_lock_factory::OwnerCheckedLockFactory;
pub use owner_record::{OwnerMark, OwnerRecord};
pub use root_key::with_root_key;
pub use spin_raw_lock::SpinRawLock;
pub use unlocked::Unlocked;
