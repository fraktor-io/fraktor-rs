use std::{
  collections::{BTreeSet, HashMap},
  mem,
};

use quote::ToTokens;
use syn::{
  Arm, BinOp, Block, Expr, ExprAssign, ExprBinary, ExprClosure, ExprForLoop, ExprIf, ExprLet, ExprLoop, ExprMatch,
  ExprMethodCall, ExprWhile, ImplItemFn, ItemFn, Local, Pat, PatIdent, TraitItemFn,
  visit::{self, Visit},
};

use crate::{
  ast, check_context::CheckContext, paths, position::Position, rule::Rule, sink::Sink, source_file::SourceFile,
};

/// Forbids a `tell` or `send_message` whose sender is the recipient itself
/// (#1845).
///
/// Pekko's `!` called outside an actor sends with `Actor.noSender`, so the
/// recipient's `sender()` is its system's dead letters. Writers reached for the
/// nearest handle instead, the recipient itself, and three bugs shipped that way
/// (#1810, #1844, #1927). The fix is `recipient.no_sender()`, or the
/// sender Pekko names when it is someone else.
///
/// The sender counts as the recipient when it is the same expression, with or
/// without `.clone()` or `&`, or a local bound earlier in the function to that
/// expression (`let sender = reply_to.clone();`, or `sender = reply_to;`).
/// Each binding has an identity of its own, so a name bound again refers to
/// something new while an alias of the old binding keeps the old one. Only a
/// place (a name, or a field of a place, with or without `&` and `.clone()`)
/// makes an alias: two locals bound to two calls such as `spawn(props)` are two
/// actors. A pattern binds its names only in its own body (`for`, an arm,
/// `if let`, `while let`, a closure, a function's parameters). A recipient that is dead
/// letters (a `dead_letters` field or a `dead_letters()` call) is exempt: in
/// fraktor noSender is the system's dead letters (`ActorRef::no_sender`), so
/// dead letters sending to itself is noSender, as Pekko's
/// `provider.deadLetters ! message` (`AskSupport.scala:617,628`). Test, bench
/// and example files are out of scope: a test that sends to itself is not a
/// noSender.
pub(crate) struct TellSelfSender;

const SENDING_METHODS: [&str; 2] = ["tell", "send_message"];

impl Rule for TellSelfSender {
  fn id(&self) -> &'static str {
    "tell-self-sender"
  }

  fn help(&self) -> &'static str {
    "Pass `recipient.no_sender()` when upstream Pekko uses `noSender`, or pass the actual sender `ActorRef` instead of the recipient itself; do not add suppression comments."
  }

  fn check(&self, file: &SourceFile, _cx: &CheckContext<'_>, sink: &mut Sink) {
    if paths::is_test_or_build_output(file.path()) || paths::is_bench_or_example(file.path()) {
      return;
    }
    let Some(ast) = file.ast() else {
      return;
    };
    let mut visitor = Visitor { sink, scopes: vec![HashMap::new()], bindings: 0, reported: BTreeSet::new() };
    visitor.visit_file(ast);
  }
}

struct Visitor<'a> {
  sink: &'a mut Sink,
  /// For each open scope, the identity each name bound there refers to.
  scopes: Vec<HashMap<String, String>>,
  /// How many bindings have been made, to give each a fresh identity.
  bindings: usize,
  /// The calls already reported, since a `while` condition is read twice.
  reported: BTreeSet<Position>,
}

impl Visitor<'_> {
  /// What `expr` refers to: a name resolves to its binding's identity, a field
  /// or a `dead_letters()` call to the one of its base; anything else to its
  /// tokens.
  fn resolve(&self, expr: &Expr) -> String {
    match peel(expr) {
      | Expr::Path(path) if path.qself.is_none() => match path.path.get_ident() {
        | Some(ident) => self.lookup(&ident.to_string()).unwrap_or_else(|| ident.to_string()),
        | None => path.to_token_stream().to_string(),
      },
      | Expr::Field(field) => format!("{} . {}", self.resolve(&field.base), field.member.to_token_stream()),
      | Expr::MethodCall(call) if is_dead_letters_call(call) => {
        format!("{} . dead_letters ()", self.resolve(&call.receiver))
      },
      | other => other.to_token_stream().to_string(),
    }
  }

  fn lookup(&self, name: &str) -> Option<String> {
    self.scopes.iter().rev().find_map(|scope| scope.get(name).cloned())
  }

  fn fresh(&mut self, name: &str) -> String {
    self.bindings += 1;
    format!("{name}#{}", self.bindings)
  }

  /// Points `name` at `identity` in the scope that bound it, or the innermost.
  fn rebind(&mut self, name: String, identity: String) {
    let index = self.scopes.iter().rposition(|scope| scope.contains_key(&name)).unwrap_or(self.scopes.len() - 1);
    self.scopes[index].insert(name, identity);
  }

  fn check_call(&mut self, call: &ExprMethodCall) {
    if !SENDING_METHODS.contains(&call.method.to_string().as_str()) || call.args.len() != 2 {
      return;
    }
    let recipient = self.resolve(&call.receiver);
    let sender = self.resolve(&call.args[1]);
    let at = ast::start(call);
    if recipient == sender && !is_dead_letters(&recipient) && self.reported.insert(at) {
      let recipient = display(&recipient);
      self.sink.report(
        at,
        format!(
          "`{}` の送り手に宛先 `{recipient}` 自身を渡している。原典が noSender なら `{recipient}.no_sender()`（`ActorRef::no_sender`、crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/actor_ref_value.rs）を、原典の送り手が別にあるならその参照を渡す（#1845）",
          call.method
        ),
      );
    }
  }
}

/// The identity each name in each open scope refers to.
type Env = Vec<HashMap<String, String>>;

impl Visitor<'_> {
  /// Runs `visit` in a scope of its own, so that the names a pattern binds
  /// there shadow the outer aliases only until the scope closes.
  fn scoped(&mut self, visit: impl FnOnce(&mut Self)) {
    self.scopes.push(HashMap::new());
    visit(self);
    self.scopes.pop();
  }

  /// Joins the environments two paths reach. A name keeps its identity when
  /// both paths agree on it. Otherwise names whose identities pair up the same
  /// way on both paths share one new identity, so two names that are the same
  /// reference on every path stay the same reference; that identity is dead
  /// letters when both paths reach dead letters.
  fn join(&mut self, left: Env, right: &Env) -> Env {
    let mut pairs: HashMap<(String, String), String> = HashMap::new();
    let mut joined = left;
    for (index, scope) in joined.iter_mut().enumerate() {
      for (name, identity) in scope.iter_mut() {
        let other =
          right.get(index).and_then(|other| other.get(name)).cloned().unwrap_or_else(|| format!("{name}#unbound"));
        if other == *identity {
          continue;
        }
        let dead_letters = is_dead_letters(identity) && is_dead_letters(&other);
        let key = (mem::take(identity), other);
        *identity = pairs
          .entry(key)
          .or_insert_with(|| {
            self.bindings += 1;
            if dead_letters {
              format!("join#{} . dead_letters ()", self.bindings)
            } else {
              format!("{name}#{}", self.bindings)
            }
          })
          .clone();
      }
    }
    joined
  }

  /// Runs `visit` as a path that may be skipped (a loop body), then joins
  /// what it reached with the environment before it.
  fn maybe(&mut self, visit: impl FnOnce(&mut Self)) {
    let before = self.scopes.clone();
    visit(self);
    let after = mem::take(&mut self.scopes);
    self.scopes = self.join(after, &before);
  }
}

impl<'ast> Visit<'ast> for Visitor<'_> {
  fn visit_block(&mut self, block: &'ast Block) {
    self.scoped(|this| visit::visit_block(this, block));
  }

  fn visit_item_fn(&mut self, item: &'ast ItemFn) {
    self.scoped(|this| visit::visit_item_fn(this, item));
  }

  fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
    self.scoped(|this| visit::visit_impl_item_fn(this, item));
  }

  fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
    self.scoped(|this| visit::visit_trait_item_fn(this, item));
  }

  fn visit_expr_closure(&mut self, closure: &'ast ExprClosure) {
    // A closure may never run, so what it assigns does not reach the code
    // after it.
    let before = self.scopes.clone();
    self.scoped(|this| visit::visit_expr_closure(this, closure));
    self.scopes = before;
  }

  fn visit_expr_match(&mut self, expr_match: &'ast ExprMatch) {
    self.visit_expr(&expr_match.expr);
    let start = self.scopes.clone();
    let mut joined: Option<Env> = None;
    for arm in &expr_match.arms {
      self.scopes = start.clone();
      self.visit_arm(arm);
      let reached = mem::take(&mut self.scopes);
      joined = Some(match joined {
        | Some(previous) => self.join(previous, &reached),
        | None => reached,
      });
    }
    self.scopes = joined.unwrap_or(start);
  }

  fn visit_arm(&mut self, arm: &'ast Arm) {
    self.scoped(|this| visit::visit_arm(this, arm));
  }

  fn visit_expr_for_loop(&mut self, for_loop: &'ast ExprForLoop) {
    self.visit_expr(&for_loop.expr);
    self.maybe(|this| {
      this.scoped(|this| {
        this.visit_pat(&for_loop.pat);
        this.visit_block(&for_loop.body);
      });
    });
  }

  fn visit_expr_loop(&mut self, expr_loop: &'ast ExprLoop) {
    self.maybe(|this| visit::visit_expr_loop(this, expr_loop));
  }

  fn visit_expr_if(&mut self, expr_if: &'ast ExprIf) {
    // The condition runs before either branch, so what it assigns reaches
    // both; the names an `if let` binds there reach the then-branch only.
    // Each branch then starts from that environment, and after the `if` only
    // what both branches agree on holds.
    self.scopes.push(HashMap::new());
    self.visit_expr(&expr_if.cond);
    let mut after_cond = self.scopes.clone();
    self.visit_block(&expr_if.then_branch);
    self.scopes.pop();
    let after_then = mem::take(&mut self.scopes);
    after_cond.pop();
    self.scopes = after_cond;
    if let Some((_, else_branch)) = &expr_if.else_branch {
      self.visit_expr(else_branch);
    }
    let after_else = mem::take(&mut self.scopes);
    self.scopes = self.join(after_then, &after_else);
  }

  fn visit_expr_let(&mut self, expr_let: &'ast ExprLet) {
    // The scrutinee of `if let` and `while let` reads the outer names, so it
    // is read before the pattern binds. The enclosing `if` or `while` holds
    // the scope where the pattern's names last.
    self.visit_expr(&expr_let.expr);
    self.visit_pat(&expr_let.pat);
  }

  /// Reads the condition, then the body as a skippable path that ends with the
  /// condition read again.
  fn visit_expr_while(&mut self, expr_while: &'ast ExprWhile) {
    self.scoped(|this| {
      this.visit_expr(&expr_while.cond);
      this.maybe(|this| {
        this.visit_block(&expr_while.body);
        this.visit_expr(&expr_while.cond);
      });
    });
  }

  fn visit_expr_binary(&mut self, binary: &'ast ExprBinary) {
    // The right side of `&&` and `||` may not run.
    self.visit_expr(&binary.left);
    if matches!(binary.op, BinOp::And(_) | BinOp::Or(_)) {
      self.maybe(|this| this.visit_expr(&binary.right));
    } else {
      self.visit_expr(&binary.right);
    }
  }

  fn visit_local(&mut self, local: &'ast Local) {
    // A `let` name is not in scope in its own initializer, so the initializer
    // is read, and its alias resolved, before the pattern binds anything.
    let mut alias = None;
    if let Some(init) = &local.init {
      self.visit_expr(&init.expr);
      if let Some((_, diverge)) = &init.diverge {
        self.visit_expr(diverge);
      }
      if is_alias_source(&init.expr) {
        alias = Some(self.resolve(&init.expr));
      }
    }
    self.visit_pat(&local.pat);
    if let (Some(name), Some(identity)) = (bound_name(&local.pat), alias) {
      self.rebind(name, identity);
    }
  }

  fn visit_pat_ident(&mut self, pat: &'ast PatIdent) {
    let name = pat.ident.to_string();
    let identity = self.fresh(&name);
    if let Some(scope) = self.scopes.last_mut() {
      scope.insert(name, identity);
    }
    visit::visit_pat_ident(self, pat);
  }

  fn visit_expr_assign(&mut self, assign: &'ast ExprAssign) {
    self.visit_expr(&assign.right);
    self.visit_expr(&assign.left);
    let Expr::Path(path) = &*assign.left else {
      return;
    };
    let Some(ident) = path.path.get_ident() else {
      return;
    };
    let name = ident.to_string();
    let identity = if is_alias_source(&assign.right) { self.resolve(&assign.right) } else { self.fresh(&name) };
    self.rebind(name, identity);
  }

  fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
    self.check_call(call);
    visit::visit_expr_method_call(self, call);
  }
}

/// `expr` without `&`, parentheses and a trailing `.clone()`, so that `x`, `&x`
/// and `x.clone()` refer alike.
fn peel(expr: &Expr) -> &Expr {
  match expr {
    | Expr::Reference(reference) => peel(&reference.expr),
    | Expr::Paren(paren) => peel(&paren.expr),
    | Expr::MethodCall(call) if call.method == "clone" && call.args.is_empty() => peel(&call.receiver),
    | _ => expr,
  }
}

fn is_dead_letters_call(call: &ExprMethodCall) -> bool {
  call.method == "dead_letters" && call.args.is_empty()
}

/// Whether a `let` or an assignment of `expr` names the same reference: a
/// name, a field of such a place, or the system's dead letters, which stays
/// noSender through the binding, however it was reached
/// (`context.system().dead_letters()`). A field of a call
/// (`spawn_holder().actor`) is a new reference each time.
fn is_alias_source(expr: &Expr) -> bool {
  match peel(expr) {
    | Expr::Path(_) => true,
    | Expr::Field(field) => is_alias_source(&field.base),
    | Expr::MethodCall(call) => is_dead_letters_call(call),
    | _ => false,
  }
}

/// The name a `let` binds, with or without a type annotation.
fn bound_name(pat: &Pat) -> Option<String> {
  match pat {
    | Pat::Ident(ident) => Some(ident.ident.to_string()),
    | Pat::Type(typed) => bound_name(&typed.pat),
    | _ => None,
  }
}

/// `identity` without the binding numbers (`sender#3` reads `sender`).
fn strip_bindings(identity: &str) -> String {
  let mut out = String::with_capacity(identity.len());
  let mut chars = identity.chars().peekable();
  while let Some(ch) = chars.next() {
    if ch == '#' && chars.peek().is_some_and(char::is_ascii_digit) {
      while chars.peek().is_some_and(char::is_ascii_digit) {
        chars.next();
      }
    } else {
      out.push(ch);
    }
  }
  out
}

/// Whether the rendered expression ends in a `dead_letters` field or call.
fn is_dead_letters(identity: &str) -> bool {
  let rendered = strip_bindings(identity);
  rendered.ends_with(". dead_letters") || rendered.ends_with(". dead_letters ()") || rendered == "dead_letters"
}

/// The rendered tokens without the spaces `to_string` puts around `.` and `(`.
fn display(identity: &str) -> String {
  strip_bindings(identity).replace(" . ", ".").replace(" (", "(").replace("( ", "(").replace(" )", ")")
}
