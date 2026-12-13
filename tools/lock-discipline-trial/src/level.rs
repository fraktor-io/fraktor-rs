// SPDX-License-Identifier: Apache-2.0

//! Lock levels, and the macro that declares them in order.

/// A level a lock sits at. Each lock of a [`KeyedCell`](crate::KeyedCell)
/// names one, and a key names the level of the lock taken last.
pub trait Level {}

/// Declares levels and their order, first to last.
///
/// `lock_order!(Driver, Task, Switch)` declares three levels and lets a
/// `Task` lock be taken under a `Driver` lock and a `Switch` lock under
/// either, never the other way.
#[macro_export]
macro_rules! lock_order {
  ($($level:ident),+ $(,)?) => {
    $(
      pub enum $level {}
      impl $crate::Level for $level {}
      impl $crate::LockAfter<$crate::Unlocked> for $level {}
    )+
    $crate::lock_order!(@after $($level),+);
  };
  (@after $first:ident $(, $rest:ident)*) => {
    $( impl $crate::LockAfter<$first> for $rest {} )*
    $crate::lock_order!(@after $($rest),*);
  };
  (@after) => {};
}
