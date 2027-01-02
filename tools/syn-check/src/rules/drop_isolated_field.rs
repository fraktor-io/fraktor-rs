// SPDX-License-Identifier: Apache-2.0
//! `drop-isolated-field`: a collection of user values stays in `DropOneByOne`.
//! The reasons, the tables and the limits are in `notes/drop-isolated-field.md`.
use std::path::Path;

use syn::{
  AngleBracketedGenericArguments, Field, Fields, GenericArgument, Generics, Ident, ItemEnum, ItemStruct, ItemType,
  PathArguments, PathSegment, Type, TypeParamBound, TypePath, visit::Visit,
};

use crate::{
  ast, check_context::CheckContext, cohesion::checkout_root, paths, position::Position, rule::Rule, sink::Sink,
  source_file::SourceFile,
};

pub(crate) const ID: &str = "drop-isolated-field";

/// Types that hold several values and drop them in one go.
pub(super) const COLLECTIONS: [&str; 8] =
  ["Vec", "VecDeque", "BTreeMap", "HashMap", "BTreeSet", "HashSet", "BinaryHeap", "LinkedList"];

/// Types, and traits of `dyn` objects, that are or directly hold a value, a failure or code of the user.
const PAYLOADS: &str = "
  ActorError Any AtomicWrite Behavior CallListener CarriedMessage CaughtFailure CauseLink ClassifiedEnvelope
  DeadLetter Effect EffectorUnstash ElementPayload Emission Envelope EnvelopeNode ErasedCarriedMessage
  ErasedMessageAdapter ErasedTimerPayload ErasedValue ErrorCause EventAdapter FailureCause Fn FnMut FnOnce Future
  MatValue Message MessageEnvelope MoveOutcome PanicPayload PersistentEnvelope PersistentRepr ReadEventAdapter
  ReceivedMessage RegisteredHook Runnable Serializer Setup StashedInput StreamError SystemMessage
  SystemTerminationCallback TransitionListener UnhandledMessage
";

/// Types that hold no value of their type arguments.
const OPAQUE: [&str; 3] = ["ActorRef", "Weak", "PhantomData"];

/// Types that keep the panic of a drop inside.
pub(super) const GUARDS: [&str; 2] = ["DropOneByOne", "UserValue"];

/// Types a guarded field may have as they are, besides `&str`.
const PLAIN: [&str; 17] = [
  "bool", "char", "f32", "f64", "i8", "i16", "i32", "i64", "i128", "isize", "u8", "u16", "u32", "u64", "u128", "usize",
  "String",
];

/// The converted types, in which each new field needs a decision.
const GUARDED: [Guarded; 7] = [
  guard(
    "crates/actor/kernel/src/kernel/actor/setup/bootstrap_setup.rs",
    "BootstrapSetup",
    &["protocol", "actor_ref_provider"],
  ),
  guard(
    "crates/actor-typed/kernel/src/context/ask_request.rs",
    "AskRequest",
    &["target", "response_timeout", "response_type", "take_reply"],
  ),
  guard("crates/actor-typed/kernel/src/context/pipe_to_self_request.rs", "PipeToSelfRequest", &[]),
  guard(
    "crates/actor-typed/kernel/src/internal/adapter/actor/adapter_cold_state.rs",
    "ActorAdapterColdState",
    &[
      "message_adapter_extractors",
      "message_adapter_ref",
      "timers",
      "effector_scope",
      "logger",
      "system",
      "erased_self_ref",
    ],
  ),
  guard("crates/actor-typed/kernel/src/internal/behavior/interceptor_behavior.rs", "InterceptorBehavior", &[]),
  guard("crates/actor-typed/kernel/src/internal/behavior/receive_behavior.rs", "ReceiveBehavior", &["_message"]),
  guard("crates/actor-typed/kernel/src/internal/behavior/stateful_behavior.rs", "StatefulBehavior", &["marker"]),
];

/// A struct whose every field isolates its drop, is plain, or is named in `inert`.
struct Guarded {
  path: &'static str,
  item: &'static str,
  /// Fields whose drop runs no code of the user, or isolates it itself.
  inert: &'static [&'static str],
}

const fn guard(path: &'static str, item: &'static str, inert: &'static [&'static str]) -> Guarded {
  Guarded { path, item, inert }
}

pub(crate) struct DropIsolatedField;

impl Rule for DropIsolatedField {
  fn id(&self) -> &'static str {
    ID
  }

  fn help(&self) -> &'static str {
    "Hold the collection in `DropOneByOne` (`fraktor_actor_kernel::kernel::drop_one_by_one`), also where another collection or a `UserValue` is around it. In a guarded type, hold the value in `DropOneByOne` or `UserValue`, or name a field that drops no code of the user in `inert` of `GUARDED` (tools/syn-check/src/rules/drop_isolated_field.rs). Because `syn checker at the base` checks candidate files against the base binary's `GUARDED` table, move a guarded type in two PRs: first remove the old `GUARDED` entry in a `tools/syn-check`-only PR, then move the file and re-add its `GUARDED` entry at the new path."
  }

  fn check(&self, file: &SourceFile, cx: &CheckContext<'_>, sink: &mut Sink) {
    let absolute = cx.workspace.canonical_key(file.path());
    let checkout = checkout_root(&absolute);
    let Ok(path) = absolute.strip_prefix(checkout) else { return };
    let Some(ast) = file.ast().filter(|_| is_in_scope(path)) else { return };
    // The crate root reports a guarded file that is gone.
    let crate_dir = path.parent().filter(|_| path.ends_with("src/lib.rs"));
    for guarded in &GUARDED {
      if crate_dir.is_some_and(|dir| Path::new(guarded.path).starts_with(dir)) && !checkout.join(guarded.path).is_file()
      {
        sink.report(Position::START, format!("`{}` is gone, so nothing guards `{}`", guarded.path, guarded.item));
      }
    }
    let guarded = GUARDED.iter().find(|guarded| Path::new(guarded.path) == path);
    let mut items = Items { guarded, seen: false, sink };
    items.visit_file(ast);
    if let (Some(guarded), false) = (guarded, items.seen) {
      sink.report(ast::start(ast), format!("`{}` is gone, so nothing guards it", guarded.item));
    }
  }
}

/// `crates/<group>/<role>/src/**` without tests. `domain` and `port` cannot depend on the guards.
pub(super) fn is_in_scope(path: &Path) -> bool {
  let parts: Vec<_> = path.iter().filter_map(|part| part.to_str()).collect();
  matches!(parts[..], ["crates", _, role, "src", _, ..] if role != "domain" && role != "port")
    && paths::is_production_crate_source(path)
}

struct Items<'a> {
  guarded: Option<&'static Guarded>,
  /// Whether the guarded type was met.
  seen: bool,
  sink: &'a mut Sink,
}

impl Items<'_> {
  fn check_fields(&mut self, owner: &str, generics: &Generics, fields: &Fields, guarded: Option<&Guarded>) {
    let scope = TypeParams::of([generics]);
    for (index, field) in fields.iter().enumerate() {
      let name = field.ident.as_ref().map_or_else(|| index.to_string(), Ident::to_string);
      let problem = if guarded.is_some_and(|guarded| !is_isolated(field) && !guarded.inert.contains(&name.as_str())) {
        "is neither isolated nor known to drop no code of the user"
      } else if scope.exposes(&field.ty, false) {
        "holds a collection of user values outside `DropOneByOne`"
      } else {
        continue;
      };
      self.sink.report(ast::decl_start(field), format!("field `{name}` of `{owner}` {problem}"));
    }
  }
}

impl<'ast> Visit<'ast> for Items<'_> {
  fn visit_item_struct(&mut self, item: &'ast ItemStruct) {
    let guarded = self.guarded.filter(|guarded| item.ident == guarded.item);
    self.seen |= guarded.is_some();
    self.check_fields(&item.ident.to_string(), &item.generics, &item.fields, guarded);
  }

  fn visit_item_enum(&mut self, item: &'ast ItemEnum) {
    for variant in &item.variants {
      self.check_fields(&format!("{}::{}", item.ident, variant.ident), &item.generics, &variant.fields, None);
    }
  }

  fn visit_item_type(&mut self, item: &'ast ItemType) {
    if TypeParams::of([&item.generics]).exposes(&item.ty, false) {
      let message = format!("type alias `{}` names a collection of user values outside `DropOneByOne`", item.ident);
      self.sink.report(ast::decl_start(item), message);
    }
  }
}

/// Whether a guarded field may stay as it is written.
fn is_isolated(field: &Field) -> bool {
  let is_str = matches!(&field.ty, Type::Reference(reference) if is_one_of(&reference.elem, &["str"]));
  is_str || is_one_of(&field.ty, &GUARDS) || is_one_of(&field.ty, &PLAIN)
}

pub(super) fn is_one_of(ty: &Type, names: &[&str]) -> bool {
  matches!(ty, Type::Path(path) if path.path.segments.last().is_some_and(|last| names.iter().any(|name| last.ident == name)))
}

/// The type parameters of the item or the function that is checked.
pub(super) struct TypeParams<'a>(Vec<&'a Ident>);

impl<'a> TypeParams<'a> {
  pub(super) fn of(generics: impl IntoIterator<Item = &'a Generics>) -> Self {
    Self(generics.into_iter().flat_map(Generics::type_params).map(|param| &param.ident).collect())
  }

  /// Leaves out the parameters that `is_plain` names.
  pub(super) fn without(mut self, is_plain: impl Fn(&Ident) -> bool) -> Self {
    self.0.retain(|param| !is_plain(param));
    self
  }

  pub(super) fn contains(&self, name: &Ident) -> bool {
    self.0.contains(&name)
  }

  /// Whether `ty` names a collection of payload that is not the direct argument of `DropOneByOne`.
  fn exposes(&self, ty: &Type, is_guarded: bool) -> bool {
    let held = held_types(ty);
    !is_guarded && is_one_of(ty, &COLLECTIONS) && held.iter().any(|held| self.holds_payload(held))
      || held.iter().any(|held| self.exposes(held, is_one_of(ty, &["DropOneByOne"])))
  }

  /// Whether the drop of a `ty` lets a panic of the user out.
  pub(super) fn holds_payload(&self, ty: &Type) -> bool {
    self.is_payload(ty) || !is_one_of(ty, &GUARDS) && held_types(ty).iter().any(|held| self.holds_payload(held))
  }

  /// `T`, `T::Item`, or a name of the table.
  fn is_payload(&self, ty: &Type) -> bool {
    let is_named = |segment: &PathSegment| PAYLOADS.split_whitespace().any(|name| segment.ident == name);
    match ty {
      | Type::Path(TypePath { path, .. }) => {
        path.segments.first().is_some_and(|first| self.contains(&first.ident))
          || path.segments.last().is_some_and(is_named)
      },
      | Type::TraitObject(object) => bound_names(&object.bounds).any(is_named),
      | _ => false,
    }
  }
}

pub(super) fn bound_names<'a>(
  bounds: impl IntoIterator<Item = &'a TypeParamBound>,
) -> impl Iterator<Item = &'a PathSegment> {
  bounds.into_iter().filter_map(|bound| match bound {
    | TypeParamBound::Trait(bound) => bound.path.segments.last(),
    | _ => None,
  })
}

/// The types directly inside `ty` of which a `ty` may hold a value. A reference, a pointer and a function hold none.
pub(super) fn held_types(ty: &Type) -> Vec<&Type> {
  match ty {
    | Type::Path(path) if !is_one_of(ty, &OPAQUE) => {
      let owner = path.qself.iter().map(|owner| &*owner.ty);
      owner.chain(path.path.segments.iter().flat_map(type_arguments)).collect()
    },
    | Type::TraitObject(object) => bound_names(&object.bounds).flat_map(type_arguments).collect(),
    | Type::Tuple(tuple) => tuple.elems.iter().collect(),
    | Type::Array(array) => vec![&array.elem],
    | Type::Slice(slice) => vec![&slice.elem],
    | Type::Paren(paren) => vec![&paren.elem],
    | _ => Vec::new(),
  }
}

/// The types between `<` and `>`. The signature in `Fn(..) -> ..` holds no value.
pub(super) fn type_arguments(segment: &PathSegment) -> Vec<&Type> {
  let PathArguments::AngleBracketed(AngleBracketedGenericArguments { args, .. }) = &segment.arguments else {
    return Vec::new();
  };
  let held = args.iter().filter_map(|argument| match argument {
    | GenericArgument::Type(ty) => Some(ty),
    | GenericArgument::AssocType(binding) => Some(&binding.ty),
    | _ => None,
  });
  held.collect()
}
