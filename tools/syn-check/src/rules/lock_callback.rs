mod fn_context;
mod lowering;
mod publication;
mod scan;
mod section_drop;
mod trait_paths;
mod type_paths;
mod user_call;
mod user_key;

use std::collections::{BTreeMap, BTreeSet};

use fn_context::FnContext;
use scan::Scan;
use syn::{
  Block, GenericArgument, GenericParam, Generics, Ident, ImplItemFn, Item, ItemFn, ItemImpl, ItemMod, ItemStruct,
  ItemTrait, ItemType, ItemUse, Path, PathArguments, ReturnType, Signature, Stmt, TraitItemFn, Type, TypeParamBound,
  visit::{self, Visit},
};
use trait_paths::TraitPaths;
use type_paths::TypePaths;

use crate::{check_context::CheckContext, paths, rule::Rule, sink::Sink, source_file::SourceFile};

/// Forbids calling code the caller does not own while a lock guard is alive:
/// a method of a generic `T` reached through a trait bound in scope (`Clone`,
/// `PartialEq`, ...), a closure or function value, `Waker::wake`, and running
/// or dropping a `Runnable`.
///
/// The locks are not re-entrant, so such code that takes the same lock again
/// never returns. The guard and its live range are found from syntax alone;
/// `notes/lock-callback.md` lists what the rule sees and what it misses.
use core::mem;
pub(crate) struct LockCallback;

impl Rule for LockCallback {
  fn id(&self) -> &'static str {
    "lock-callback"
  }

  fn help(&self) -> &'static str {
    "Release the lock guard (or return the callback/value out of `LockCell::with`) before invoking callbacks, generic trait methods, `Waker::wake`, or `Runnable::run`, and before dropping external values such as a `Runnable`; do not add suppression comments."
  }

  fn check(&self, file: &SourceFile, _cx: &CheckContext<'_>, sink: &mut Sink) {
    if paths::is_test_or_build_output(file.path()) || paths::is_bench_or_example(file.path()) {
      return;
    }
    let Some(ast) = file.ast() else {
      return;
    };
    let mut facts = FileFacts { plain_timer_key: user_key::has_plain_timer_key(file.path()), ..FileFacts::default() };
    facts.visit_file(ast);
    let mut items = Items {
      facts: &facts,
      outer: Vec::new(),
      in_raw_lock_impl: false,
      target: None,
      module: Vec::new(),
      block_locals: Vec::new(),
      sink,
    };
    items.visit_file(ast);
  }
}

/// What the file declares that the scan of a body needs.
#[derive(Default)]
struct FileFacts {
  /// Whether the file is in a crate group whose `TimerKey` runs no code of the
  /// user.
  plain_timer_key: bool,
  /// The functions that return a lock guard, such as
  /// `fn lock(&self) -> MutexGuard<'_, State>`.
  guard_fns: BTreeSet<String>,
  /// The fields of every struct, with the resolved identity of the struct that
  /// declares each. A positional field is named by its index.
  owned_fields: Vec<OwnedField>,
  /// The generics of every struct, by resolved struct identity, with the scope
  /// where the struct is declared.
  struct_generics: BTreeMap<String, StructGenerics>,
  /// The type aliases of the file, by resolved alias identity
  /// (`sinks::Shared`).
  aliases: BTreeMap<String, Alias>,
  /// The structs, type aliases, modules and imports of the file, to resolve
  /// struct targets and alias paths from the module where they are written
  /// (#2014).
  types: TypePaths,
  /// The traits, modules and imports of the file, to resolve a trait bound to
  /// the trait it names (`trait Callback: Fn()` gives `Callback` the
  /// supertrait `Fn`, #2007).
  traits: TraitPaths,
  /// Functions and methods declared in the file, keyed by name, for tracing
  /// whether a helper called inside `LockCell::with` stores, returns, or drops
  /// a closure parameter (#1424).
  fn_bodies: BTreeMap<String, Vec<FnBody>>,
  /// Last path segment and path of the enclosing `impl` target while collecting
  /// `fn_bodies`.
  impl_owner: Option<(String, Path)>,
  /// The module the visit is in, as the path of `mod` names from the file.
  module: Vec<String>,
  /// Names bound by `use`, `mod`, `type`, or `struct` in each enclosing block
  /// within the current module (`None` for a `use` that shadows outer items,
  /// `Some(segment)` for a block-local `mod`, `type`, or `struct`'s
  /// position-tagged segment). Non-empty when inside a block (so module-level
  /// tables are not polluted); cleared while visiting an inline `mod`.
  block_locals: Vec<BTreeMap<String, Option<String>>>,
}

impl FileFacts {
  fn resolve_alias(&self, scope: &ResolveScope, path: &Path) -> Option<(String, &Alias)> {
    let id = self.types.resolve_alias(scope, path)?;
    let alias = self.aliases.get(&id)?;
    Some((id, alias))
  }

  fn record_fn(&mut self, sig: &Signature, body: &Block, owner: Option<(String, Path)>) {
    let params = sig
      .inputs
      .iter()
      .filter_map(|arg| match arg {
        | syn::FnArg::Receiver(_) => None,
        | syn::FnArg::Typed(typed) => match typed.pat.as_ref() {
          | syn::Pat::Ident(ident) => Some(Some(ident.ident.to_string())),
          | _ => Some(None),
        },
      })
      .collect();
    let (owner_name, owner_path) = match owner {
      | Some((name, path)) => (Some(name), Some(path)),
      | None => (None, None),
    };
    let scope = ResolveScope { module: self.module.clone(), block_locals: collect_block_locals(&self.block_locals) };
    self.fn_bodies.entry(sig.ident.to_string()).or_default().push(FnBody {
      module: self.module.clone(),
      scope,
      owner: owner_name,
      owner_path,
      is_async: sig.asyncness.is_some(),
      params,
      body: body.clone(),
    });
  }
}

fn type_last_ident(ty: &Type) -> Option<(String, Path)> {
  match ty {
    | Type::Path(path) if path.qself.is_none() => {
      let ident = path.path.segments.last()?.ident.to_string();
      Some((ident, path.path.clone()))
    },
    | Type::Reference(reference) => type_last_ident(&reference.elem),
    | Type::Paren(paren) => type_last_ident(&paren.elem),
    | Type::Group(group) => type_last_ident(&group.elem),
    | _ => None,
  }
}

/// The generics of a struct together with the scope where its fields and
/// bounds resolve.
struct StructGenerics {
  scope: ResolveScope,
  generics: Generics,
}

/// The module and block-local bindings where a path resolves.
///
/// Each entry in `block_locals` maps a name bound in an enclosing block to
/// `None` (a `use` that shadows outer items) or `Some(segment)` (a
/// block-local `mod`, `type`, or `struct`'s position-tagged segment in
/// `module`).
#[derive(Clone, Default)]
pub(super) struct ResolveScope {
  pub(super) module: Vec<String>,
  pub(super) block_locals: BTreeMap<String, Option<String>>,
}

/// A field and the resolved identity of the struct that declares it.
struct OwnedField {
  owner: String,
  name: String,
  ty: Type,
}

/// A function or method body in the same file, used to trace closure fate
/// across helper calls inside `LockCell::with` (#1424).
pub(super) struct FnBody {
  pub(super) module: Vec<String>,
  pub(super) scope: ResolveScope,
  pub(super) owner: Option<String>,
  pub(super) owner_path: Option<Path>,
  pub(super) is_async: bool,
  pub(super) params: Vec<Option<String>>,
  pub(super) body: Block,
}

/// A type alias: the scope where its body and defaults resolve, its type and
/// const parameters in order, and the type it stands for.
struct Alias {
  scope: ResolveScope,
  params: Vec<Param>,
  ty: Type,
}

/// A type or const parameter of an alias or a struct, in the order of the
/// declaration, which is the order of the arguments that fill them. Lifetime
/// parameters take no place: their arguments are left out of the list too.
struct Param {
  name: String,
  /// The default of a type parameter (`T = Box<dyn EventSink>`).
  default: Option<Type>,
}

/// The type and const parameters of `generics`, in order.
fn positional_params(generics: &Generics) -> Vec<Param> {
  generics
    .params
    .iter()
    .filter_map(|param| match param {
      | GenericParam::Type(param) => Some(Param { name: param.ident.to_string(), default: param.default.clone() }),
      | GenericParam::Const(param) => Some(Param { name: param.ident.to_string(), default: None }),
      | GenericParam::Lifetime(_) => None,
    })
    .collect()
}

/// The type and const arguments of a path segment, in order: `Some` for a
/// type, `None` for a const (`{ N }`). A bare `N` parses as a type, and takes
/// its place like any other argument.
fn positional_args(arguments: &PathArguments) -> Vec<Option<Type>> {
  match arguments {
    | PathArguments::AngleBracketed(arguments) => arguments
      .args
      .iter()
      .filter_map(|argument| match argument {
        | GenericArgument::Type(ty) => Some(Some(ty.clone())),
        | GenericArgument::Const(_) => Some(None),
        | _ => None,
      })
      .collect(),
    | _ => Vec::new(),
  }
}

/// The struct of the file that an `impl` is for, and the type and const
/// arguments the `impl` gives it (`G` in `impl<G: Fn()> Renamed<G>`).
#[derive(Clone)]
struct ImplTarget {
  name: String,
  args: Vec<Option<Type>>,
}

impl<'ast> Visit<'ast> for FileFacts {
  fn visit_signature(&mut self, signature: &'ast Signature) {
    if let ReturnType::Type(_, output) = &signature.output
      && names_lock_guard(output)
    {
      self.guard_fns.insert(signature.ident.to_string());
    }
  }

  fn visit_item_struct(&mut self, item: &'ast ItemStruct) {
    let segment = tagged_segment(&item.ident, !self.block_locals.is_empty());
    let owner = self.types.add_struct(&self.module, &segment);
    let scope = ResolveScope { module: self.module.clone(), block_locals: collect_block_locals(&self.block_locals) };
    for (index, field) in item.fields.iter().enumerate() {
      let field_name = field.ident.as_ref().map_or_else(|| index.to_string(), ToString::to_string);
      self.owned_fields.push(OwnedField { owner: owner.clone(), name: field_name, ty: field.ty.clone() });
    }
    self.struct_generics.insert(owner, StructGenerics { scope, generics: item.generics.clone() });
    visit::visit_item_struct(self, item);
  }

  fn visit_item_type(&mut self, item: &'ast ItemType) {
    let segment = tagged_segment(&item.ident, !self.block_locals.is_empty());
    let id = self.types.add_alias(&self.module, &segment);
    let scope = ResolveScope { module: self.module.clone(), block_locals: collect_block_locals(&self.block_locals) };
    let params = positional_params(&item.generics);
    self.aliases.insert(id, Alias { scope, params, ty: item.ty.as_ref().clone() });
    visit::visit_item_type(self, item);
  }

  fn visit_item_trait(&mut self, item: &'ast ItemTrait) {
    let supertraits = item
      .supertraits
      .iter()
      .filter_map(|bound| match bound {
        | TypeParamBound::Trait(bound) => Some(bound.path.clone()),
        | _ => None,
      })
      .collect();
    let scope = ResolveScope { module: self.module.clone(), block_locals: collect_block_locals(&self.block_locals) };
    self.traits.add_trait(scope, &item.ident.to_string(), supertraits);
    visit::visit_item_trait(self, item);
  }

  fn visit_item_mod(&mut self, item: &'ast ItemMod) {
    let enclosing_blocks = mem::take(&mut self.block_locals);
    self.module.push(tagged_segment(&item.ident, !enclosing_blocks.is_empty()));
    self.traits.add_module(&self.module);
    self.types.add_module(&self.module);
    visit::visit_item_mod(self, item);
    self.module.pop();
    self.block_locals = enclosing_blocks;
  }

  fn visit_item_use(&mut self, item: &'ast ItemUse) {
    if self.block_locals.is_empty() {
      self.traits.add_use(&self.module, item);
      self.types.add_use(&self.module, item);
    }
  }

  fn visit_item_impl(&mut self, item: &'ast ItemImpl) {
    let owner = type_last_ident(&item.self_ty);
    let previous = mem::replace(&mut self.impl_owner, owner);
    visit::visit_item_impl(self, item);
    self.impl_owner = previous;
  }

  fn visit_item_fn(&mut self, item: &'ast ItemFn) {
    self.record_fn(&item.sig, &item.block, None);
    let previous = self.impl_owner.take();
    visit::visit_item_fn(self, item);
    self.impl_owner = previous;
  }

  fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
    self.record_fn(&item.sig, &item.block, self.impl_owner.clone());
    let previous = self.impl_owner.take();
    visit::visit_impl_item_fn(self, item);
    self.impl_owner = previous;
  }

  fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
    if let Some(body) = &item.default {
      self.record_fn(&item.sig, body, None);
    }
    let previous = self.impl_owner.take();
    visit::visit_trait_item_fn(self, item);
    self.impl_owner = previous;
  }

  fn visit_block(&mut self, block: &'ast Block) {
    self.block_locals.push(block_local_bindings(block));
    visit::visit_block(self, block);
    self.block_locals.pop();
  }
}

/// The path segment for an item. A `mod`, `type`, or `struct` declared inside
/// a block gets a position-tagged segment so it cannot collide with an outer
/// `use` or another block's item of the same name.
fn tagged_segment(ident: &Ident, in_block: bool) -> String {
  if !in_block {
    return ident.to_string();
  }
  let start = ident.span().start();
  format!("{ident}#{}_{}", start.line, start.column)
}

/// The names bound by direct `use`, `mod`, `type`, or `struct` items in
/// `block`.
///
/// A `use` maps to `None` (shadowing outer items); a `mod`, `type`, or
/// `struct` maps to `Some(segment)` with its position-tagged segment in the
/// enclosing module.
fn block_local_bindings(block: &Block) -> BTreeMap<String, Option<String>> {
  let mut bindings = BTreeMap::new();
  for stmt in &block.stmts {
    match stmt {
      | Stmt::Item(Item::Use(item_use)) => {
        for name in trait_paths::use_names(&item_use.tree) {
          bindings.insert(name, None);
        }
      },
      | Stmt::Item(Item::Mod(item_mod)) => {
        bindings.insert(item_mod.ident.to_string(), Some(tagged_segment(&item_mod.ident, true)));
      },
      | Stmt::Item(Item::Type(item_type)) => {
        bindings.insert(item_type.ident.to_string(), Some(tagged_segment(&item_type.ident, true)));
      },
      | Stmt::Item(Item::Struct(item_struct)) => {
        bindings.insert(item_struct.ident.to_string(), Some(tagged_segment(&item_struct.ident, true)));
      },
      | _ => {},
    }
  }
  bindings
}

fn collect_block_locals(stack: &[BTreeMap<String, Option<String>>]) -> BTreeMap<String, Option<String>> {
  let mut locals = BTreeMap::new();
  for frame in stack {
    for (name, target) in frame {
      locals.insert(name.clone(), target.clone());
    }
  }
  locals
}

/// Whether `ty` names a guard of a mutex or a read-write lock anywhere in it,
/// so that `Option<MutexGuard<..>>` counts too.
fn names_lock_guard(ty: &Type) -> bool {
  struct Finder(bool);
  impl<'ast> Visit<'ast> for Finder {
    fn visit_path_segment(&mut self, segment: &'ast syn::PathSegment) {
      let name = segment.ident.to_string();
      if name.ends_with("Guard") && (name.contains("Mutex") || name.contains("RwLock")) {
        self.0 = true;
      }
      visit::visit_path_segment(self, segment);
    }
  }
  let mut finder = Finder(false);
  finder.visit_type(ty);
  finder.0
}

/// The struct of the file that an `impl` is for, resolved from `scope`, with
/// the type arguments of its last segment.
fn impl_target(self_ty: &Type, scope: &ResolveScope, facts: &FileFacts) -> Option<ImplTarget> {
  let Type::Path(path) = self_ty else {
    return None;
  };
  if path.qself.is_some() {
    return None;
  }
  let name = facts.types.resolve_struct(scope, &path.path)?;
  let segment = path.path.segments.last()?;
  Some(ImplTarget { name, args: positional_args(&segment.arguments) })
}

/// The one place the rule does not look: the bodies of `lock` and `try_lock`
/// in an `impl` of `RawLock` (`fraktor_actor_port::sync::RawLock`).
///
/// Each body is the closed lock section itself: it takes the guard and runs
/// `section`, the closure that `LockCell::with` passes. The rule exists to keep
/// code the caller does not own out from under a guard, and `section` is not
/// such code: by invariant I16 (`kernel/sync/lock_cell.rs`) it is a kernel
/// closure that only moves values in and out of the cell and never reaches an
/// actor, a reference or a handler. Every other method of the same `impl`, and
/// a `lock` method of any other trait or of an inherent `impl`, is checked as
/// usual. The owner allowed this exclusion for `lock` in #1266, and for
/// `try_lock`, which #1380 added as the same section entered without waiting,
/// in #1287.
const RAW_LOCK_TRAIT: &str = "RawLock";
const RAW_LOCK_METHODS: [&str; 2] = ["lock", "try_lock"];

/// Walks the items of a file and scans every function body, with the generics
/// of the enclosing `impl` or `trait` in scope.
struct Items<'a, 's> {
  facts: &'a FileFacts,
  outer: Vec<&'a Generics>,
  /// Whether the innermost `impl` implements `RawLock`.
  in_raw_lock_impl: bool,
  /// The struct of the file that the innermost `impl` is for.
  target: Option<ImplTarget>,
  /// The module the visit is in, where paths and bounds in its items are
  /// resolved.
  module: Vec<String>,
  /// Names bound by `use`, `mod`, `type`, or `struct` in each enclosing block
  /// within the current module.
  block_locals: Vec<BTreeMap<String, Option<String>>>,
  sink: &'s mut Sink,
}

impl<'a> Items<'a, '_> {
  fn scope(&self) -> ResolveScope {
    ResolveScope { module: self.module.clone(), block_locals: collect_block_locals(&self.block_locals) }
  }

  fn scan(&mut self, signature: &'a Signature, body: &'a Block) {
    let mut generics = self.outer.clone();
    generics.push(&signature.generics);
    let scope = self.scope();
    let cx = FnContext::new(&generics, signature, body, self.facts, self.target.clone(), &scope);
    Scan::new(&cx, self.sink).block(body, false);
  }
}

impl<'a> Visit<'a> for Items<'a, '_> {
  fn visit_item_impl(&mut self, item: &'a ItemImpl) {
    let implements_raw_lock = item
      .trait_
      .as_ref()
      .and_then(|(_, path, _)| path.segments.last())
      .is_some_and(|segment| segment.ident == RAW_LOCK_TRAIT);
    let enclosing = mem::replace(&mut self.in_raw_lock_impl, implements_raw_lock);
    let scope = self.scope();
    let target = impl_target(&item.self_ty, &scope, self.facts)
      .filter(|target| self.facts.struct_generics.contains_key(&target.name));
    let enclosing_target = mem::replace(&mut self.target, target);
    self.outer.push(&item.generics);
    visit::visit_item_impl(self, item);
    self.outer.pop();
    self.target = enclosing_target;
    self.in_raw_lock_impl = enclosing;
  }

  fn visit_item_mod(&mut self, item: &'a ItemMod) {
    let enclosing_blocks = mem::take(&mut self.block_locals);
    self.module.push(tagged_segment(&item.ident, !enclosing_blocks.is_empty()));
    visit::visit_item_mod(self, item);
    self.module.pop();
    self.block_locals = enclosing_blocks;
  }

  fn visit_block(&mut self, block: &'a Block) {
    self.block_locals.push(block_local_bindings(block));
    visit::visit_block(self, block);
    self.block_locals.pop();
  }

  fn visit_item_trait(&mut self, item: &'a ItemTrait) {
    self.outer.push(&item.generics);
    visit::visit_item_trait(self, item);
    self.outer.pop();
  }

  fn visit_item_fn(&mut self, item: &'a ItemFn) {
    let outer = mem::take(&mut self.outer);
    self.scan(&item.sig, &item.block);
    visit::visit_item_fn(self, item);
    self.outer = outer;
  }

  fn visit_impl_item_fn(&mut self, item: &'a ImplItemFn) {
    if !(self.in_raw_lock_impl && RAW_LOCK_METHODS.iter().any(|method| item.sig.ident == method)) {
      self.scan(&item.sig, &item.block);
    }
    let outer = mem::take(&mut self.outer);
    visit::visit_impl_item_fn(self, item);
    self.outer = outer;
  }

  fn visit_trait_item_fn(&mut self, item: &'a TraitItemFn) {
    if let Some(body) = &item.default {
      self.scan(&item.sig, body);
    }
    let outer = mem::take(&mut self.outer);
    visit::visit_trait_item_fn(self, item);
    self.outer = outer;
  }
}
