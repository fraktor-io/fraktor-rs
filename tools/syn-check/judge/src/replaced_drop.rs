//! lock-callback (a): an assignment made while a lock guard is alive, whose
//! place goes through a field declared with a trait object or a closure type.
//! The old value the assignment replaces is dropped under the guard, and its
//! `Drop` is code the caller does not own (#868).

/// A name, numbered by the lowering (`event_sink`, `F`).
pub type Name = u32;

/// The last segment of a trait bound.
#[derive(Clone, Copy)]
pub enum Trait {
  Fn,
  FnMut,
  FnOnce,
  Other,
}

/// One subterm of a declared type, in the order syn's visitor meets it.
#[derive(Clone, Copy)]
pub enum TyNode {
  /// `dyn Trait`.
  TraitObject,
  /// A path of one segment without arguments, such as `F` or `String`.
  Ident(Name),
  /// A trait bound written in the type, such as the `Fn()` of `impl Fn()`.
  Bound(Trait),
  /// Any other subterm.
  Other,
}

/// A type parameter and the last segments of its bounds, from its list and
/// the `where` clause.
pub struct Generic {
  pub name: Name,
  pub bounds: Vec<Trait>,
}

/// A field of a struct of the file. A positional field is named by its index
/// (`0` in `struct Tuple(Mutex<..>)`).
pub struct FieldDecl {
  /// The struct that declares the field.
  pub owner: Name,
  pub name: Name,
  /// The type parameters of the struct and their bounds, from its own list,
  /// its `where` clause, and the `impl` in scope when it is for this struct.
  pub generics: Vec<Generic>,
  /// Every subterm of the declared type.
  pub ty: Vec<TyNode>,
}

/// A field read on the way to a place: `name`, and the struct it belongs to
/// when the lowering knows it (`self.name` in an `impl` of a struct of the
/// file).
#[derive(Clone, Copy)]
pub struct FieldRef {
  pub name: Name,
  pub owner: Option<Name>,
}

/// One step of a place expression, outermost first: `*slot.inner.0` is
/// `Deref`, `Unnamed`, `Field(inner)` and then the root `slot`.
#[derive(Clone, Copy)]
pub enum Step {
  /// `.name`.
  Field(FieldRef),
  /// `.0` of a struct the lowering does not know. On `self` in an `impl` of a
  /// struct of the file, `.0` is `Field` named `0`.
  Unnamed,
  /// The receiver of a method call.
  MethodCall,
  Index,
  /// `?`.
  Try,
  /// `&` and `&mut`.
  Reference,
  /// `*`.
  Deref,
  /// `-` and `!`.
  OtherUnary,
  /// `( )`.
  Paren,
  /// An invisible group from a macro.
  Group,
}

/// What the steps end at.
#[derive(Clone, Copy)]
pub enum Root {
  /// A path of one segment, such as `slot` or `self`.
  Ident(Name),
  /// Any other path.
  Path,
  /// Any other expression, such as `mutex.lock()` seen as a call.
  Other,
}

pub struct Place {
  pub steps: Vec<Step>,
  pub root: Root,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum BindingKind {
  /// A lock guard bound by `let`.
  Guard,
  /// A borrow into a temporary guard that the `let` extends.
  BorrowedGuard,
  /// A closure literal.
  ClosureLiteral,
  /// The parameter of a `with` section's closure.
  SectionPlace,
  Value,
}

/// A `let` binding in scope, innermost last.
pub struct Binding {
  pub name: Option<Name>,
  pub kind: BindingKind,
  /// The fields read on the way to the lock the binding took.
  pub fields: Vec<FieldRef>,
}

/// What the scan knows where the assignment is.
pub struct Context {
  pub fields: Vec<FieldDecl>,
  /// The type parameters of the function and the enclosing `impl` or `trait`.
  pub generics: Vec<Generic>,
  pub bindings: Vec<Binding>,
}

/// One assignment `place = ..`.
pub struct Assign {
  /// Whether a guard is alive or the assignment is in a `with` section.
  pub live: bool,
  pub place: Place,
}

/// The rule, as data the engine reads.
pub struct Rule {
  /// Report only an assignment made while a guard is alive.
  pub only_while_live: bool,
  /// A trait object makes a field foreign.
  pub trait_objects: bool,
  /// A generic or a bound of these traits makes a field foreign.
  pub closure_traits: [Trait; 3],
  /// Also look at the fields a bound guard was taken through.
  pub through_bound_guards: bool,
  /// The bindings that write through a guard.
  pub guard_kinds: [BindingKind; 3],
  /// Look a field up in the struct that owns it, when the field reference
  /// names one, instead of in every struct with a field of that name.
  pub match_owner: bool,
}

pub const LOCK_CALLBACK: Rule = Rule {
  only_while_live: true,
  trait_objects: true,
  closure_traits: [Trait::Fn, Trait::FnMut, Trait::FnOnce],
  through_bound_guards: true,
  guard_kinds: [BindingKind::Guard, BindingKind::BorrowedGuard, BindingKind::SectionPlace],
  match_owner: true,
};

/// The field whose old value the assignment drops under the guard, if any.
pub fn judge(rule: &Rule, cx: &Context, assign: &Assign) -> Option<Name> {
  if rule.only_while_live && !assign.live {
    return None;
  }
  match foreign_on_the_way(rule, cx, &assign.place) {
    | Some(name) => Some(name),
    | None => {
      if rule.through_bound_guards {
        foreign_through_guard(rule, cx, &assign.place)
      } else {
        None
      }
    },
  }
}

/// The first field named on the way to the place that holds foreign code.
pub fn foreign_on_the_way(rule: &Rule, cx: &Context, place: &Place) -> Option<Name> {
  let mut i = 0;
  while i < place.steps.len() {
    match place.steps[i] {
      | Step::Field(field) => {
        if field_holds_foreign(rule, cx, field) {
          return Some(field.name);
        }
      },
      | _ => {},
    }
    i += 1;
  }
  None
}

/// The first field that the guard the place writes through was taken through
/// and that holds foreign code.
pub fn foreign_through_guard(rule: &Rule, cx: &Context, place: &Place) -> Option<Name> {
  match written_binding(rule, cx, place) {
    | None => None,
    | Some(b) => first_foreign(rule, cx, &cx.bindings[b].fields),
  }
}

/// The first of `fields` that holds foreign code.
pub fn first_foreign(rule: &Rule, cx: &Context, fields: &[FieldRef]) -> Option<Name> {
  let mut i = 0;
  while i < fields.len() {
    if field_holds_foreign(rule, cx, fields[i]) {
      return Some(fields[i].name);
    }
    i += 1;
  }
  None
}

/// The index of the guard binding the place writes through: the root of a
/// chain of steps that stay in the value the root names, when it is not the
/// bare name. Every step but `-` and `!` stays there; a method call does by
/// lifetime elision (`as_mut`, `get_mut`, `unwrap` borrow from the receiver).
pub fn written_binding(rule: &Rule, cx: &Context, place: &Place) -> Option<usize> {
  if is_bare_path(place) {
    return None;
  }
  let mut i = 0;
  while i < place.steps.len() {
    match place.steps[i] {
      | Step::OtherUnary => return None,
      | _ => {},
    }
    i += 1;
  }
  match place.root {
    | Root::Ident(name) => match innermost(cx, name) {
      | None => None,
      | Some(b) => {
        if is_guard_kind(rule, cx.bindings[b].kind) {
          Some(b)
        } else {
          None
        }
      },
    },
    | _ => None,
  }
}

/// Whether the place is a path under parentheses only, such as `slot`.
pub fn is_bare_path(place: &Place) -> bool {
  let mut i = 0;
  while i < place.steps.len() {
    match place.steps[i] {
      | Step::Paren | Step::Group => {},
      | _ => return false,
    }
    i += 1;
  }
  match place.root {
    | Root::Ident(_) | Root::Path => true,
    | Root::Other => false,
  }
}

/// The index of the last binding named `name`.
pub fn innermost(cx: &Context, name: Name) -> Option<usize> {
  let mut i = cx.bindings.len();
  while i > 0 {
    i -= 1;
    match cx.bindings[i].name {
      | Some(bound) => {
        if bound == name {
          return Some(i);
        }
      },
      | None => {},
    }
  }
  None
}

pub fn is_guard_kind(rule: &Rule, kind: BindingKind) -> bool {
  let mut i = 0;
  while i < 3 {
    if same_kind(rule.guard_kinds[i], kind) {
      return true;
    }
    i += 1;
  }
  false
}

fn same_kind(a: BindingKind, b: BindingKind) -> bool {
  matches!(
    (a, b),
    (BindingKind::Guard, BindingKind::Guard)
      | (BindingKind::BorrowedGuard, BindingKind::BorrowedGuard)
      | (BindingKind::ClosureLiteral, BindingKind::ClosureLiteral)
      | (BindingKind::SectionPlace, BindingKind::SectionPlace)
      | (BindingKind::Value, BindingKind::Value)
  )
}

/// Whether a declaration of `field` holds foreign code: a field of that name
/// in its owner when the reference names one, else in any struct of the file.
pub fn field_holds_foreign(rule: &Rule, cx: &Context, field: FieldRef) -> bool {
  let mut i = 0;
  while i < cx.fields.len() {
    if decl_matches(rule, cx, field, &cx.fields[i]) {
      return true;
    }
    i += 1;
  }
  false
}

/// Whether `decl` declares `field` and holds foreign code.
pub fn decl_matches(rule: &Rule, cx: &Context, field: FieldRef, decl: &FieldDecl) -> bool {
  decl.name == field.name
    && owner_matches(rule, field.owner, decl.owner)
    && ty_holds_foreign(rule, cx, &decl.generics, &decl.ty)
}

fn owner_matches(rule: &Rule, owner: Option<Name>, declared: Name) -> bool {
  match owner {
    | Some(owner) => !rule.match_owner || owner == declared,
    | None => true,
  }
}

/// Whether a subterm of `ty` holds foreign code. `own` are the type
/// parameters of the struct that declares the field.
pub fn ty_holds_foreign(rule: &Rule, cx: &Context, own: &[Generic], ty: &[TyNode]) -> bool {
  let mut i = 0;
  while i < ty.len() {
    if node_is_foreign(rule, cx, own, ty[i]) {
      return true;
    }
    i += 1;
  }
  false
}

pub fn node_is_foreign(rule: &Rule, cx: &Context, own: &[Generic], node: TyNode) -> bool {
  match node {
    | TyNode::TraitObject => rule.trait_objects,
    | TyNode::Ident(name) => generic_is_closure(rule, &cx.generics, name) || generic_is_closure(rule, own, name),
    | TyNode::Bound(t) => is_closure_trait(rule, t),
    | TyNode::Other => false,
  }
}

/// Whether a type parameter named `name` in scope is bounded by a closure trait.
pub fn generic_is_closure(rule: &Rule, generics: &[Generic], name: Name) -> bool {
  let mut i = 0;
  while i < generics.len() {
    if generic_matches(rule, &generics[i], name) {
      return true;
    }
    i += 1;
  }
  false
}

/// Whether `generic` is named `name` and bounded by a closure trait.
pub fn generic_matches(rule: &Rule, generic: &Generic, name: Name) -> bool {
  generic.name == name && bounds_have_closure(rule, &generic.bounds)
}

pub fn bounds_have_closure(rule: &Rule, bounds: &[Trait]) -> bool {
  let mut i = 0;
  while i < bounds.len() {
    if is_closure_trait(rule, bounds[i]) {
      return true;
    }
    i += 1;
  }
  false
}

pub fn is_closure_trait(rule: &Rule, t: Trait) -> bool {
  let mut i = 0;
  while i < 3 {
    if same_trait(rule.closure_traits[i], t) {
      return true;
    }
    i += 1;
  }
  false
}

/// `Other` names every trait that is not a closure trait, so it never
/// matches, not even itself.
fn same_trait(a: Trait, b: Trait) -> bool {
  matches!((a, b), (Trait::Fn, Trait::Fn) | (Trait::FnMut, Trait::FnMut) | (Trait::FnOnce, Trait::FnOnce))
}
