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

//! A value of the mapped diagnostic context.

use alloc::boxed::Box;
use alloc::string::String;
use core::any::{Any, TypeId};
use core::fmt;

use crate::kernel::sync::Arc;

use core::any;
type Value = dyn Any + Send + Sync;

/// How two values are compared.
///
/// A value is compared one way for its whole life, and values compared in
/// different ways are never equal, so equality stays symmetric and transitive
/// whichever side is on the left.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Comparison {
  /// By the `PartialEq` of the held type (`MdcValue::new`).
  Value,
  /// By the identity of the held allocation (`MdcValue::opaque`).
  Identity,
}

/// A value of the mapped diagnostic context.
///
/// Mirrors the `Any` of Pekko's `Logging.MDC`, which is `Map[String, Any]`: a
/// value keeps its own type, so the integer `1` and the string `"1"` stay
/// apart, and a type of the caller's own can be a value.
///
/// A value made by [`MdcValue::new`] equals another value of the same type
/// whose `PartialEq` says so, and shows its `Debug` text. A value made by
/// [`MdcValue::opaque`] needs neither trait: it equals only its own copies, as
/// Java's default `equals` does, and shows its type name, as Java's default
/// `toString` shows the class. The two kinds never equal each other, so
/// equality is symmetric and transitive whichever side is on the left.
///
/// The `Display` text is the one that a logger writes for the value, as Pekko
/// writes it with `String.valueOf`: a string is its text and not its `Debug`
/// form, and an absent string is `null`.
///
/// The value is shared, not copied, when the value is cloned, so a clone of an
/// event or of a diagnostic context carries the same values. A value cannot be
/// changed after it is made.
///
/// `From` builds a value compared by `PartialEq` for the strings and the
/// common primitives. Both `&str` and `String` are held as a `String`, so
/// `MdcValue::from("1") == MdcValue::from(String::from("1"))`.
///
/// # Examples
///
/// ```
/// use fraktor_actor_kernel::kernel::actor::logging::{Mdc, MdcValue};
///
/// let mut mdc = Mdc::new();
/// mdc.insert(String::from("requestId"), MdcValue::from(1_i32));
/// mdc.insert(String::from("user"), MdcValue::from("alice"));
///
/// assert_eq!(mdc["requestId"].downcast_ref::<i32>(), Some(&1));
/// assert_ne!(mdc["requestId"], MdcValue::from("1"));
/// assert_eq!(mdc["user"].downcast_ref::<String>().map(String::as_str), Some("alice"));
/// assert_eq!(mdc["user"].to_string(), "alice");
/// assert_eq!(MdcValue::new(None::<String>).to_string(), "null");
/// ```
#[derive(Clone)]
pub struct MdcValue {
  value: Arc<Value>,
  comparison: Comparison,
  eq: fn(&Value, &Value) -> bool,
  fmt: fn(&Value, &mut fmt::Formatter<'_>) -> fmt::Result,
}

impl MdcValue {
  /// Holds `value`, compared by `PartialEq` and shown by `Debug`.
  pub fn new<T: Any + PartialEq + fmt::Debug + Send + Sync>(value: T) -> Self {
    Self {
      value: Arc::from(Box::new(value) as Box<Value>),
      comparison: Comparison::Value,
      eq: |left, right| match (left.downcast_ref::<T>(), right.downcast_ref::<T>()) {
        | (Some(left), Some(right)) => left == right,
        | _ => false,
      },
      fmt: |value, formatter| match value.downcast_ref::<T>() {
        | Some(value) => fmt::Debug::fmt(value, formatter),
        | None => Ok(()),
      },
    }
  }

  /// Holds `value` of a type with neither `PartialEq` nor `Debug`: it equals
  /// only its own copies, as Java's default `equals`, and shows its type name,
  /// as Java's default `toString` shows the class. It never equals a value
  /// made by [`MdcValue::new`], even one of the same type and contents.
  pub fn opaque<T: Any + Send + Sync>(value: T) -> Self {
    Self {
      value: Arc::from(Box::new(value) as Box<Value>),
      comparison: Comparison::Identity,
      eq: |_, _| false,
      fmt: |_, formatter| formatter.write_str(any::type_name::<T>()),
    }
  }

  /// Returns the value when it is a `T`.
  pub fn downcast_ref<T: Any>(&self) -> Option<&T> {
    (*self.value).downcast_ref::<T>()
  }

  /// Returns whether the value is a `T`.
  pub fn is<T: Any>(&self) -> bool {
    (*self.value).type_id() == TypeId::of::<T>()
  }
}

impl PartialEq for MdcValue {
  fn eq(&self, other: &Self) -> bool {
    if self.comparison != other.comparison {
      return false;
    }
    match self.comparison {
      | Comparison::Identity => Arc::ptr_eq(&self.value, &other.value),
      | Comparison::Value => {
        (*self.value).type_id() == (*other.value).type_id() && (self.eq)(&*self.value, &*other.value)
      },
    }
  }
}

impl fmt::Debug for MdcValue {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    (self.fmt)(&*self.value, formatter)
  }
}

/// Writes the text that a logger writes for the value.
///
/// Mirrors the `String.valueOf` of `Slf4jLogger.withMdc` (Slf4jLogger.scala:153)
/// and the string interpolation of `StdOutLogger.formatMDC`
/// (Logging.scala:1092-1097), which write the same text. A `String` or a
/// `&'static str`, alone or in `Some`, is its text. The `None` of an
/// `Option<String>` or an `Option<&'static str>` stands for Pekko's `null` and
/// is `null`. Any other value, another `Option` included, is its `Debug` text.
impl fmt::Display for MdcValue {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    if let Some(text) = self.downcast_ref::<String>() {
      formatter.write_str(text)
    } else if let Some(text) = self.downcast_ref::<&'static str>() {
      formatter.write_str(text)
    } else if let Some(text) = self.downcast_ref::<Option<String>>() {
      formatter.write_str(text.as_deref().unwrap_or("null"))
    } else if let Some(text) = self.downcast_ref::<Option<&'static str>>() {
      formatter.write_str(text.unwrap_or("null"))
    } else {
      fmt::Debug::fmt(self, formatter)
    }
  }
}

impl From<&str> for MdcValue {
  fn from(value: &str) -> Self {
    Self::new(String::from(value))
  }
}

impl From<String> for MdcValue {
  fn from(value: String) -> Self {
    Self::new(value)
  }
}

macro_rules! from_value {
  ($($t:ty),*) => {$(
    impl From<$t> for MdcValue {
      fn from(value: $t) -> Self {
        Self::new(value)
      }
    }
  )*};
}

from_value!(i32, i64, u32, u64, usize, bool, f64);
