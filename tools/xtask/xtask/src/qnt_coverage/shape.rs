// SPDX-License-Identifier: Apache-2.0
//! Types with every name resolved: aliases are replaced and type parameters are filled in.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use super::{
  scope::{ModuleId, Scopes},
  source::{Ty, TypeBody},
};

/// A sum type by the module that declares it.
pub(super) type TypeId = (ModuleId, String);

/// A variant of a sum type.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Variant {
  pub(super) ty:   TypeId,
  pub(super) name: String,
}

/// A variant that a trace shows, with the sum types whose payloads hold it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Sighting {
  pub(super) variant: Variant,
  pub(super) inside:  Vec<TypeId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Shape {
  Sum {
    id:       TypeId,
    payloads: BTreeMap<String, Option<Shape>>,
  },
  Record(BTreeMap<String, Shape>),
  Map(Box<Shape>, Box<Shape>),
  Tuple(Vec<Shape>),
  /// `Set[..]` and `List[..]`: every item has the shape of the argument. A type without a sum
  /// inside, as `int`, has no argument.
  Items(Vec<Shape>),
}

/// The meaning of the type parameters inside a declaration.
type Arguments = BTreeMap<String, Shape>;

/// Resolves the types of one variable.
pub(super) struct Expansion<'s, 'a> {
  scopes: &'s Scopes<'a>,
  /// The declarations being expanded. One inside itself is a cycle, which Quint rejects.
  open:   Vec<TypeId>,
}

impl<'s, 'a> Expansion<'s, 'a> {
  pub(super) fn of(scopes: &'s Scopes<'a>, module: ModuleId, ty: &Ty) -> Shape {
    Expansion { scopes, open: Vec::new() }.expand(module, ty, &Arguments::new())
  }

  fn expand(&mut self, module: ModuleId, ty: &Ty, filled: &Arguments) -> Shape {
    match ty {
      | Ty::Record(fields) => {
        Shape::Record(fields.iter().map(|(name, ty)| (name.clone(), self.expand(module, ty, filled))).collect())
      },
      | Ty::Tuple(items) => Shape::Tuple(self.expand_all(module, items, filled)),
      | Ty::Map(key, value) => {
        Shape::Map(Box::new(self.expand(module, key, filled)), Box::new(self.expand(module, value, filled)))
      },
      | Ty::Named { path, args } => self.named(module, path, args, filled),
    }
  }

  fn expand_all(&mut self, module: ModuleId, tys: &[Ty], filled: &Arguments) -> Vec<Shape> {
    tys.iter().map(|ty| self.expand(module, ty, filled)).collect()
  }

  fn named(&mut self, module: ModuleId, path: &[String], args: &[Ty], filled: &Arguments) -> Shape {
    if let [name] = path {
      if let Some(shape) = filled.get(name) {
        return shape.clone();
      }
    }
    // The arguments belong to the module that writes them, not to the one that declares the type.
    let args = self.expand_all(module, args, filled);
    let Some((owner, decl)) = self.scopes.type_named(module, path) else { return Shape::Items(args) };
    let id = (owner, path.last().cloned().unwrap_or_default());
    if self.open.contains(&id) {
      return Shape::Items(Vec::new());
    }
    let filled: Arguments = decl.params.iter().cloned().zip(args).collect();
    self.open.push(id.clone());
    let shape = match &decl.body {
      | TypeBody::Alias(ty) => self.expand(owner, ty, &filled),
      | TypeBody::Sum(variants) => {
        let mut payloads = BTreeMap::new();
        for (name, payload) in variants {
          payloads.insert(name.clone(), payload.as_ref().map(|ty| self.expand(owner, ty, &filled)));
        }
        Shape::Sum { id, payloads }
      },
    };
    self.open.pop();
    shape
  }
}

impl Shape {
  /// The variants of this type itself, without those of its payloads.
  pub(super) fn variants(&self) -> BTreeSet<Variant> {
    match self {
      | Shape::Sum { id, payloads } => {
        payloads.keys().map(|name| Variant { ty: id.clone(), name: name.clone() }).collect()
      },
      | _ => BTreeSet::new(),
    }
  }

  /// Adds the variants that a value of this type can hold. Action types and their payloads are
  /// inputs, not state.
  pub(super) fn reach(&self, actions: &BTreeSet<TypeId>, reached: &mut BTreeSet<Variant>) {
    match self {
      | Shape::Sum { id, payloads } if !actions.contains(id) => {
        reached.extend(self.variants());
        payloads.values().flatten().for_each(|shape| shape.reach(actions, reached));
      },
      | Shape::Sum { .. } => {},
      | Shape::Record(fields) => fields.values().for_each(|shape| shape.reach(actions, reached)),
      | Shape::Map(key, value) => [key, value].into_iter().for_each(|shape| shape.reach(actions, reached)),
      | Shape::Tuple(shapes) | Shape::Items(shapes) => {
        shapes.iter().for_each(|shape| shape.reach(actions, reached));
      },
    }
  }

  /// Adds the variants that `value` shows. `inside` names the sum types around it.
  pub(super) fn walk(&self, value: &Value, inside: &mut Vec<TypeId>, seen: &mut BTreeSet<Sighting>) {
    match self {
      | Shape::Record(fields) => {
        for (name, shape) in fields {
          value.get(name).into_iter().for_each(|value| shape.walk(value, inside, seen));
        }
      },
      | Shape::Tuple(shapes) => {
        for (shape, value) in shapes.iter().zip(items(value.get("#tup").unwrap_or(value))) {
          shape.walk(value, inside, seen);
        }
      },
      | Shape::Map(key_shape, value_shape) => {
        for pair in items(value.get("#map").unwrap_or(value)) {
          if let [key, value] = items(pair) {
            key_shape.walk(key, inside, seen);
            value_shape.walk(value, inside, seen);
          }
        }
      },
      | Shape::Items(shapes) => {
        for shape in shapes {
          items(value.get("#set").unwrap_or(value)).iter().for_each(|value| shape.walk(value, inside, seen));
        }
      },
      | Shape::Sum { id, payloads } => {
        let Some(tag) = value.get("tag").unwrap_or(value).as_str() else { return };
        let Some(payload) = payloads.get(tag) else { return };
        let variant = Variant { ty: id.clone(), name: tag.to_owned() };
        seen.insert(Sighting { variant, inside: inside.clone() });
        if let (Some(shape), Some(value)) = (payload, value.get("value")) {
          inside.push(id.clone());
          shape.walk(value, inside, seen);
          inside.pop();
        }
      },
    }
  }
}

fn items(value: &Value) -> &[Value] {
  value.as_array().map_or(&[], Vec::as_slice)
}
