// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! An immutable multi-map whose value type depends on the key type.
//!
//! Mirrors `org.apache.pekko.util.TypedMultiMap`.

mod erased_value;
mod type_function;
mod value_set;

pub use type_function::TypeFunction;

use alloc::collections::BTreeMap;
use core::{
  any::Any,
  borrow::Borrow,
  fmt,
  hash::{Hash, Hasher},
  marker::PhantomData,
};

use value_set::ValueSet;

use crate::kernel::drop_one_by_one::DropOneByOne;

#[cfg(test)]
#[path = "typed_multi_map_test.rs"]
mod tests;

/// An immutable multi-map that expresses the value type as a type function of
/// the key type.
///
/// Mirrors the public class `org.apache.pekko.util.TypedMultiMap[T, K]`. `T`
/// is the type that every key is kept as, and `F` is the [`TypeFunction`] that
/// names the value type of each key type. A key type borrows its `T`, where a
/// key type in Scala is a subtype of `T`. Every operation returns a new map and
/// leaves this one as it was.
///
/// ```
/// # use fraktor_actor_port::ExecutionHost;
/// # struct Host;
/// # impl ExecutionHost for Host {
/// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
/// #     body();
/// #     Ok(())
/// #   }
/// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
/// #     panic!("resumed")
/// #   }
/// #   fn context_id(&self) -> Option<usize> {
/// #     None
/// #   }
/// #
/// #   fn random_u64(&self) -> u64 {
/// #     0x5eed
/// #   }
/// # }
/// # fraktor_actor_port::define_execution_host!(Host);
/// use core::{any::Any, borrow::Borrow, fmt::Debug, marker::PhantomData};
/// use fraktor_actor_kernel::kernel::collections::typed_multi_map::{TypeFunction, TypedMultiMap};
///
/// struct Key<V>(u32, PhantomData<V>);
///
/// impl<V> Borrow<u32> for Key<V> {
///   fn borrow(&self) -> &u32 {
///     &self.0
///   }
/// }
///
/// // The type function from `Key<V>` to `V`.
/// struct KeyToValue;
///
/// impl<V: Any + Debug + Eq + Send + Sync> TypeFunction<Key<V>> for KeyToValue {
///   type Value = V;
/// }
///
/// let number: Key<i32> = Key(1, PhantomData);
/// let text: Key<&str> = Key(2, PhantomData);
/// let map = TypedMultiMap::<u32, KeyToValue>::empty().inserted(&number, 42).inserted(&text, "a");
/// assert_eq!(map.get(&number).collect::<Vec<_>>(), [&42]);
/// assert_eq!(map.get(&text).collect::<Vec<_>>(), [&"a"]);
/// ```
///
/// Key types that borrow equal `T`s name the same entry. They should select
/// the same value type because [`get`](Self::get) visits the entire set.
pub struct TypedMultiMap<T, F> {
  map: DropOneByOne<BTreeMap<T, ValueSet>>,
  function: PhantomData<fn() -> F>,
}

impl<T, F> TypedMultiMap<T, F> {
  /// Creates the empty map.
  ///
  /// Corresponds to Pekko's `TypedMultiMap.empty`.
  #[must_use]
  pub const fn empty() -> Self {
    Self::over(DropOneByOne(BTreeMap::new()))
  }

  /// Returns the keys of the map, in ascending order.
  ///
  /// A key leaves the map with its last value. [`set_all`](Self::set_all) with
  /// no value keeps the key, as in Pekko.
  ///
  /// Corresponds to Pekko's `keySet`.
  pub fn key_set(&self) -> impl Iterator<Item = &T> {
    self.map.keys()
  }

  const fn over(map: DropOneByOne<BTreeMap<T, ValueSet>>) -> Self {
    Self { map, function: PhantomData }
  }
}

impl<T: Clone + Ord, F> TypedMultiMap<T, F> {
  /// Returns a map that has `value` added to the values of `key`.
  ///
  /// Corresponds to Pekko's `inserted(key)(value)`.
  ///
  /// A value of another type than the key type asks for does not compile, as
  /// in "reject invalid insertions" of Pekko v2.0.0's `TypedMultiMapSpec`
  /// (L71-73):
  ///
  /// ```compile_fail,E0308
  /// # use core::borrow::Borrow;
  /// # use fraktor_actor_kernel::kernel::collections::typed_multi_map::{TypeFunction, TypedMultiMap};
  /// # struct Key(u32);
  /// # impl Borrow<u32> for Key { fn borrow(&self) -> &u32 { &self.0 } }
  /// # struct KeyToValue;
  /// # impl TypeFunction<Key> for KeyToValue { type Value = i32; }
  /// TypedMultiMap::<u32, KeyToValue>::empty().inserted(&Key(1), 42_i64);
  /// ```
  ///
  /// The same call with an `i32` compiles, so the example above fails only
  /// because of the type of its value:
  ///
  /// ```
  /// # use fraktor_actor_port::ExecutionHost;
  /// # struct Host;
  /// # impl ExecutionHost for Host {
  /// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
  /// #     body();
  /// #     Ok(())
  /// #   }
  /// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
  /// #     panic!("resumed")
  /// #   }
  /// #   fn context_id(&self) -> Option<usize> {
  /// #     None
  /// #   }
  /// #
  /// #   fn random_u64(&self) -> u64 {
  /// #     0x5eed
  /// #   }
  /// # }
  /// # fraktor_actor_port::define_execution_host!(Host);
  /// # use core::borrow::Borrow;
  /// # use fraktor_actor_kernel::kernel::collections::typed_multi_map::{TypeFunction, TypedMultiMap};
  /// # struct Key(u32);
  /// # impl Borrow<u32> for Key { fn borrow(&self) -> &u32 { &self.0 } }
  /// # struct KeyToValue;
  /// # impl TypeFunction<Key> for KeyToValue { type Value = i32; }
  /// let map = TypedMultiMap::<u32, KeyToValue>::empty().inserted(&Key(1), 42_i32);
  /// assert_eq!(map.key_set().count(), 1);
  /// ```
  #[must_use]
  pub fn inserted<Q>(&self, key: &Q, value: F::Value) -> Self
  where
    Q: Borrow<T>,
    F: TypeFunction<Q>,
  {
    let key = key.borrow();
    let values = self.map.get(key).cloned().unwrap_or_default();
    self.updated(key, values.inserted(value))
  }

  /// Returns the values of `key`, each once, and none when the key is not in
  /// the map.
  ///
  /// Corresponds to Pekko's `get(key)`.
  ///
  /// # Panics
  ///
  /// The iterator panics when it reaches a value of a different type.
  /// This can happen if another key type borrows the same key but selects
  /// a different value type.
  pub fn get<'a, Q>(&'a self, key: &Q) -> impl Iterator<Item = &'a F::Value>
  where
    Q: Borrow<T>,
    F: TypeFunction<Q>,
  {
    self.map.get(key.borrow()).into_iter().flat_map(ValueSet::values::<F::Value>)
  }

  /// Returns a map that has `value` removed from all keys.
  ///
  /// Corresponds to Pekko's `valueRemoved(value)`, which takes any value.
  #[must_use]
  pub fn value_removed<V: Any>(&self, value: &V) -> Self {
    let entries = self.map.iter().filter_map(|(key, values)| {
      ValueSet::without_value(Some(values), value).map(|remaining| (key.clone(), remaining))
    });
    Self::over(DropOneByOne(entries.collect()))
  }

  /// Returns a map that has `key` and all its values removed.
  ///
  /// Corresponds to Pekko's `keyRemoved(key)`.
  #[must_use]
  pub fn key_removed<Q: Borrow<T>>(&self, key: &Q) -> Self {
    let mut map = self.map.clone();
    drop(DropOneByOne(map.remove_entry(key.borrow())));
    Self::over(map)
  }

  /// Returns a map that has `value` removed from the values of `key`.
  ///
  /// Corresponds to Pekko's `removed(key)(value)`.
  ///
  /// A value of another type than the key type asks for does not compile, as
  /// in "reject invalid removals" of Pekko v2.0.0's `TypedMultiMapSpec`
  /// (L75-77):
  ///
  /// ```compile_fail,E0308
  /// # use core::borrow::Borrow;
  /// # use fraktor_actor_kernel::kernel::collections::typed_multi_map::{TypeFunction, TypedMultiMap};
  /// # struct Key(u32);
  /// # impl Borrow<u32> for Key { fn borrow(&self) -> &u32 { &self.0 } }
  /// # struct KeyToValue;
  /// # impl TypeFunction<Key> for KeyToValue { type Value = i32; }
  /// TypedMultiMap::<u32, KeyToValue>::empty().removed(&Key(1), &42_i64);
  /// ```
  ///
  /// The same call with an `i32` compiles, so the example above fails only
  /// because of the type of its value:
  ///
  /// ```
  /// # use fraktor_actor_port::ExecutionHost;
  /// # struct Host;
  /// # impl ExecutionHost for Host {
  /// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
  /// #     body();
  /// #     Ok(())
  /// #   }
  /// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
  /// #     panic!("resumed")
  /// #   }
  /// #   fn context_id(&self) -> Option<usize> {
  /// #     None
  /// #   }
  /// #
  /// #   fn random_u64(&self) -> u64 {
  /// #     0x5eed
  /// #   }
  /// # }
  /// # fraktor_actor_port::define_execution_host!(Host);
  /// # use core::borrow::Borrow;
  /// # use fraktor_actor_kernel::kernel::collections::typed_multi_map::{TypeFunction, TypedMultiMap};
  /// # struct Key(u32);
  /// # impl Borrow<u32> for Key { fn borrow(&self) -> &u32 { &self.0 } }
  /// # struct KeyToValue;
  /// # impl TypeFunction<Key> for KeyToValue { type Value = i32; }
  /// let map = TypedMultiMap::<u32, KeyToValue>::empty().removed(&Key(1), &42_i32);
  /// assert_eq!(map.key_set().count(), 0);
  /// ```
  #[must_use]
  pub fn removed<Q>(&self, key: &Q, value: &F::Value) -> Self
  where
    Q: Borrow<T>,
    F: TypeFunction<Q>,
  {
    let key = key.borrow();
    match ValueSet::without_value(self.map.get(key), value) {
      | Some(values) => self.updated(key, values),
      | None => self.key_removed(key),
    }
  }

  /// Returns a map that has `values` in place of the values of `key`. The key
  /// is in the new map even when `values` is empty.
  ///
  /// Corresponds to Pekko's `setAll(key)(values)`.
  #[must_use]
  pub fn set_all<Q>(&self, key: &Q, values: impl IntoIterator<Item = F::Value>) -> Self
  where
    Q: Borrow<T>,
    F: TypeFunction<Q>,
  {
    let values = values.into_iter().fold(ValueSet::default(), |set, value| set.inserted(value));
    self.updated(key.borrow(), values)
  }

  /// Returns a map that has the entries of both maps. A key that is in both
  /// has the values of `other` alone.
  ///
  /// Corresponds to Pekko's `++(other)`.
  #[must_use]
  pub fn concat(&self, other: &Self) -> Self {
    let mut map = self.map.clone();
    for (key, values) in other.map.iter() {
      put(&mut map, key, values.clone());
    }
    Self::over(map)
  }

  fn updated(&self, key: &T, values: ValueSet) -> Self {
    let mut map = self.map.clone();
    put(&mut map, key, values);
    Self::over(map)
  }
}

/// Gives `key` the `values`. A key that is there stays, so no copy of it goes.
fn put<T: Clone + Ord>(map: &mut BTreeMap<T, ValueSet>, key: &T, values: ValueSet) {
  if let Some(held) = map.get_mut(key) {
    *held = values;
  } else {
    map.insert(key.clone(), values);
  }
}

impl<T: Clone, F> Clone for TypedMultiMap<T, F> {
  fn clone(&self) -> Self {
    Self::over(self.map.clone())
  }
}

impl<T, F> Default for TypedMultiMap<T, F> {
  fn default() -> Self {
    Self::empty()
  }
}

impl<T: PartialEq, F> PartialEq for TypedMultiMap<T, F> {
  fn eq(&self, other: &Self) -> bool {
    self.map == other.map
  }
}

impl<T: Eq, F> Eq for TypedMultiMap<T, F> {}

impl<T: Hash, F> Hash for TypedMultiMap<T, F> {
  /// Hashes each key with the number of its values. The values are left out,
  /// because equal maps can hold them in different orders.
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.map.hash(state);
  }
}

impl<T: fmt::Debug, F> fmt::Debug for TypedMultiMap<T, F> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_tuple("TypedMultiMap").field(&*self.map).finish()
  }
}
