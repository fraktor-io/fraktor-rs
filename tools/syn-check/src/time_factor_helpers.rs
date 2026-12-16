// SPDX-License-Identifier: Apache-2.0

//! AST analysis of local non-wall-clock wait helpers for `check_test_time_factor.py`.

use std::collections::{HashMap, HashSet};

use syn::ext::IdentExt;
use syn::{
  Block, Expr, Fields, GenericArgument, ImplItem, Item, Macro, Pat, Path, PathArguments, QSelf, ReturnType, Signature,
  Stmt, Token, Type, UseTree, punctuated::Punctuated,
};

const WAIT_NAMES: &[&str] = &[
  "ask_with_status",
  "ask_with_timeout",
  "await_assert",
  "await_envelope",
  "await_result",
  "await_signal_for",
  "await_start",
  "await_timeout",
  "block_until",
  "eventually",
  "expect_no_message",
  "expect_no_message_for",
  "expect_no_message_within",
  "expect_event_within",
  "finishes_within",
  "graceful_stop",
  "park_timeout",
  "poll_within",
  "recv_timeout",
  "resolve_one",
  "run_until",
  "sleep",
  "start_timeout",
  "timeout",
  "try_await_result",
  "wait",
  "wait_async",
  "wait_for_start",
  "wait_timeout",
  "wait_timeout_while",
  "within",
  "within_range",
];

const WRAPPER_TYPES: &[&str] = &["Arc", "Box", "Cell", "Mutex", "Option", "Pin", "Rc", "RefCell", "Result", "RwLock"];

const TRANSPARENT_MACROS: &[&str] = &[
  "assert",
  "assert_eq",
  "assert_ne",
  "debug_assert",
  "debug_assert_eq",
  "debug_assert_ne",
  "dbg",
  "eprint",
  "eprintln",
  "format",
  "format_args",
  "matches",
  "panic",
  "print",
  "println",
  "todo",
  "unimplemented",
  "unreachable",
  "vec",
  "write",
  "writeln",
];

const PASSTHROUGH_METHODS: &[&str] =
  &["as_mut", "as_ref", "borrow", "borrow_mut", "clone", "deref", "deref_mut", "expect", "lock", "unwrap"];

type FnId = usize;
type ModId = usize;

struct FnInfo<'a> {
  id: FnId,
  name: String,
  owner: Option<String>,
  mod_id: ModId,
  return_type: Option<String>,
  sig: &'a Signature,
  block: &'a Block,
  item_env: ScopeEnv,
}

#[derive(Default)]
struct FileIndex<'a> {
  fns: Vec<FnInfo<'a>>,
  methods: HashMap<(ModId, String, String), Vec<FnId>>,
  module_free_fns: HashMap<(ModId, String), Vec<FnId>>,
  child_mods: HashMap<(ModId, String), ModId>,
  parent_mod: HashMap<ModId, ModId>,
  struct_fields: HashMap<(ModId, String, String), String>,
  known_types: HashSet<(ModId, String)>,
  effective_waits: HashSet<String>,
  instant_names: HashSet<String>,
  next_mod_id: ModId,
  fn_ids_by_ptr: HashMap<usize, FnId>,
}

#[derive(Clone, Default)]
struct ScopeEnv {
  bindings: HashMap<String, Option<String>>,
  manual_clocks: HashSet<String>,
  imports_manual_time: bool,
  testkit_shadowed: bool,
  local_free_fns: HashMap<String, Vec<FnId>>,
  has_glob_use: bool,
}

fn is_conditional(attrs: &[syn::Attribute]) -> bool {
  attrs.iter().any(|attr| attr.path().is_ident("cfg") || attr.path().is_ident("cfg_attr"))
}

fn clock_use(tree: &UseTree, prefix: &str, record: &mut impl FnMut(&str, bool)) {
  match tree {
    | UseTree::Path(path) => {
      let next = format!("{prefix}{}::", path.ident.unraw());
      clock_use(&path.tree, &next, record);
    },
    | UseTree::Group(group) => {
      for member in &group.items {
        clock_use(member, prefix, record);
      }
    },
    | UseTree::Name(name) => {
      let ident = name.ident.unraw().to_string();
      if ident == "self" {
        record(prefix.trim_end_matches("::").rsplit("::").next().unwrap_or_default(), false);
      } else {
        record(&ident, prefix == "fraktor_testkit_typed::" && ident == "ManualTime");
      }
    },
    | UseTree::Rename(rename) => record(&rename.rename.unraw().to_string(), false),
    | UseTree::Glob(_) => record("*", false),
  }
}

impl ScopeEnv {
  // Item declarations apply to the entire scope, including calls before the declaration.
  fn bind_clock_items<'a>(&mut self, items: impl Iterator<Item = &'a Item>) {
    let mut imported = false;
    let mut shadowed = false;
    let mut crate_shadowed = false;
    let mut record = |name: &str, direct: bool| match name {
      | "ManualTime" if direct => imported = true,
      | "ManualTime" | "*" => shadowed = true,
      | "fraktor_testkit_typed" => crate_shadowed = true,
      | _ => {},
    };
    for item in items {
      let ident = match item {
        | Item::Use(i) => {
          let conditional = is_conditional(&i.attrs);
          clock_use(&i.tree, "", &mut |name, direct| record(name, direct && !conditional));
          continue;
        },
        | Item::Struct(i) => &i.ident,
        | Item::Enum(i) => &i.ident,
        | Item::Type(i) => &i.ident,
        | Item::Trait(i) => &i.ident,
        | Item::Union(i) => &i.ident,
        | Item::Mod(i) => &i.ident,
        | Item::ExternCrate(i) => i.rename.as_ref().map_or(&i.ident, |(_, alias)| alias),
        | _ => continue,
      };
      record(&ident.unraw().to_string(), false);
    }
    self.testkit_shadowed |= crate_shadowed;
    let visible = if imported { !self.testkit_shadowed } else { self.imports_manual_time };
    self.imports_manual_time = visible && !shadowed;
  }

  fn bind_clock_block(&mut self, block: &Block) {
    self.bind_clock_items(block.stmts.iter().filter_map(|stmt| match stmt {
      | Stmt::Item(item) => Some(item),
      | _ => None,
    }));
  }
}

struct CandidateCall {
  line: usize,
  col: usize,
  targets: Vec<FnId>,
}

/// Returns `(line, col)` pairs (1-based line, 0-based char column) for calls
/// to local non-wall-clock helpers or direct ManualTime advances.
pub fn non_wall_clock_call_sites(source: &str) -> Vec<(usize, usize)> {
  let Ok(file) = syn::parse_file(source) else {
    return Vec::new();
  };
  let mut index = FileIndex {
    effective_waits: WAIT_NAMES.iter().map(|&name| name.to_string()).collect(),
    instant_names: HashSet::from(["Instant".to_string(), "SystemTime".to_string()]),
    next_mod_id: 1,
    ..FileIndex::default()
  };
  index.collect_items(&file.items, 0, true, &ScopeEnv::default());
  let has_wait_def = index.fns.iter().any(|info| WAIT_NAMES.contains(&info.name.as_str()));
  if !has_wait_def && !source.contains("expect_no_message_for") {
    return Vec::new();
  }

  let mut wall_clock = HashSet::new();
  let mut edges: HashMap<FnId, Vec<FnId>> = HashMap::new();
  let mut candidates = Vec::new();
  let mut manual_sites = Vec::new();

  for info in &index.fns {
    let mut env = info.item_env.clone();
    bind_sig_inputs(info.sig, info.owner.as_deref(), &mut env);
    if info.sig.generics.type_params().any(|param| param.ident.unraw() == "ManualTime") {
      env.imports_manual_time = false;
    }
    let mut walker = BodyWalker {
      index: &index,
      current: info,
      is_wall_clock: false,
      edges: Vec::new(),
      candidates: &mut candidates,
      manual_sites: &mut manual_sites,
    };
    walker.walk_block(info.block, &env);
    if walker.is_wall_clock {
      wall_clock.insert(info.id);
    }
    edges.insert(info.id, walker.edges);
  }

  propagate_wall_clock(&mut wall_clock, &edges);

  let mut safe: Vec<(usize, usize)> = candidates
    .into_iter()
    .filter(|site| !site.targets.is_empty() && site.targets.iter().all(|id| !wall_clock.contains(id)))
    .map(|site| (site.line, site.col))
    .collect();
  safe.extend(manual_sites);
  safe.sort_unstable();
  safe.dedup();
  safe
}

fn propagate_wall_clock(wall_clock: &mut HashSet<FnId>, edges: &HashMap<FnId, Vec<FnId>>) {
  let mut changed = true;
  while changed {
    changed = false;
    for (&fn_id, targets) in edges {
      if !wall_clock.contains(&fn_id) && targets.iter().any(|target| wall_clock.contains(target)) {
        wall_clock.insert(fn_id);
        changed = true;
      }
    }
  }
}

impl<'a> FileIndex<'a> {
  fn collect_items(&mut self, items: &'a [Item], mod_id: ModId, is_mod_top: bool, item_env: &ScopeEnv) {
    let mut scope = item_env.clone();
    scope.bind_clock_items(items.iter());
    let item_env = &scope;
    for item in items {
      match item {
        | Item::Struct(item_struct) => {
          let name = item_struct.ident.to_string();
          self.known_types.insert((mod_id, name.clone()));
          if let Fields::Named(fields) = &item_struct.fields {
            for field in &fields.named {
              if let (Some(ident), Some(field_ty)) = (&field.ident, unwrap_type(&field.ty, None)) {
                self.struct_fields.insert((mod_id, name.clone(), ident.to_string()), field_ty);
              }
            }
          }
        },
        | Item::Impl(item_impl) => {
          let mut impl_env = item_env.clone();
          if item_impl.generics.type_params().any(|param| param.ident.unraw() == "ManualTime") {
            impl_env.imports_manual_time = false;
          }
          let item_env = &impl_env;
          let owner = unwrap_type(&item_impl.self_ty, None);
          if let Some(ref owner_name) = owner {
            self.known_types.insert((mod_id, owner_name.clone()));
          }
          for impl_item in &item_impl.items {
            if let ImplItem::Fn(method) = impl_item {
              let id = self.register_fn(
                method.sig.ident.to_string(),
                owner.clone(),
                mod_id,
                &method.sig,
                &method.block,
                false,
                item_env.clone(),
              );
              if let Some(ref owner_name) = owner {
                self.methods.entry((mod_id, owner_name.clone(), method.sig.ident.to_string())).or_default().push(id);
              }
              self.collect_block(&method.block, mod_id, item_env);
            }
          }
        },
        | Item::Fn(item_fn) => {
          let id = self.register_fn(
            item_fn.sig.ident.to_string(),
            None,
            mod_id,
            &item_fn.sig,
            &item_fn.block,
            is_mod_top,
            item_env.clone(),
          );
          self.fn_ids_by_ptr.insert(std::ptr::from_ref(item_fn) as usize, id);
          self.collect_block(&item_fn.block, mod_id, item_env);
        },
        | Item::Mod(item_mod) => {
          if let Some((_, content)) = &item_mod.content {
            let child_mod = self.next_mod_id;
            self.next_mod_id += 1;
            self.child_mods.insert((mod_id, item_mod.ident.to_string()), child_mod);
            self.parent_mod.insert(child_mod, mod_id);
            self.collect_items(content, child_mod, true, &ScopeEnv::default());
          }
        },
        | Item::Use(item_use) => {
          self.collect_use_aliases(&item_use.tree);
        },
        | _ => {},
      }
    }
  }

  fn collect_block(&mut self, block: &'a Block, mod_id: ModId, parent_item_env: &ScopeEnv) {
    let mut block_env = parent_item_env.clone();
    block_env.bind_clock_block(block);
    let mut nested_fn_ids: Vec<(FnId, &'a Block)> = Vec::new();
    let mut block_fns: HashMap<String, Vec<FnId>> = HashMap::new();
    for stmt in &block.stmts {
      if let Stmt::Item(Item::Use(item_use)) = stmt {
        self.collect_use_aliases(&item_use.tree);
        bind_use_tree(&item_use.tree, &mut block_env);
      } else if let Stmt::Item(Item::Fn(item_fn)) = stmt {
        let id = self.register_fn(
          item_fn.sig.ident.to_string(),
          None,
          mod_id,
          &item_fn.sig,
          &item_fn.block,
          false,
          ScopeEnv::default(),
        );
        self.fn_ids_by_ptr.insert(std::ptr::from_ref(item_fn) as usize, id);
        block_fns.entry(item_fn.sig.ident.to_string()).or_default().push(id);
        nested_fn_ids.push((id, &item_fn.block));
      }
    }
    for (name, ids) in block_fns {
      block_env.local_free_fns.insert(name, ids);
    }
    for (id, fn_block) in nested_fn_ids {
      self.fns[id].item_env = block_env.clone();
      self.collect_block(fn_block, mod_id, &block_env);
    }
    for stmt in &block.stmts {
      match stmt {
        | Stmt::Item(Item::Fn(_) | Item::Use(_)) => {},
        | Stmt::Item(item) => self.collect_items(std::slice::from_ref(item), mod_id, false, &block_env),
        | Stmt::Local(local) => {
          if let Some(init) = &local.init {
            self.collect_expr(&init.expr, mod_id, &block_env);
            if let Some((_, diverge)) = &init.diverge {
              self.collect_expr(diverge, mod_id, &block_env);
            }
          }
        },
        | Stmt::Expr(expr, _) => self.collect_expr(expr, mod_id, &block_env),
        | Stmt::Macro(_) => {},
      }
    }
  }

  fn collect_expr(&mut self, expr: &'a Expr, mod_id: ModId, item_env: &ScopeEnv) {
    match expr {
      | Expr::Block(b) => self.collect_block(&b.block, mod_id, item_env),
      | Expr::Async(a) => self.collect_block(&a.block, mod_id, item_env),
      | Expr::Unsafe(u) => self.collect_block(&u.block, mod_id, item_env),
      | Expr::Loop(l) => self.collect_block(&l.body, mod_id, item_env),
      | Expr::ForLoop(fl) => {
        self.collect_expr(&fl.expr, mod_id, item_env);
        self.collect_block(&fl.body, mod_id, item_env);
      },
      | Expr::While(w) => {
        self.collect_expr(&w.cond, mod_id, item_env);
        self.collect_block(&w.body, mod_id, item_env);
      },
      | Expr::If(i) => {
        self.collect_expr(&i.cond, mod_id, item_env);
        self.collect_block(&i.then_branch, mod_id, item_env);
        if let Some((_, else_expr)) = &i.else_branch {
          self.collect_expr(else_expr, mod_id, item_env);
        }
      },
      | Expr::Match(m) => {
        self.collect_expr(&m.expr, mod_id, item_env);
        for arm in &m.arms {
          if let Some((_, guard)) = &arm.guard {
            self.collect_expr(guard, mod_id, item_env);
          }
          self.collect_expr(&arm.body, mod_id, item_env);
        }
      },
      | Expr::Closure(c) => self.collect_expr(&c.body, mod_id, item_env),
      | Expr::Call(c) => {
        self.collect_expr(&c.func, mod_id, item_env);
        for arg in &c.args {
          self.collect_expr(arg, mod_id, item_env);
        }
      },
      | Expr::MethodCall(m) => {
        self.collect_expr(&m.receiver, mod_id, item_env);
        for arg in &m.args {
          self.collect_expr(arg, mod_id, item_env);
        }
      },
      | Expr::Paren(p) => self.collect_expr(&p.expr, mod_id, item_env),
      | Expr::Group(g) => self.collect_expr(&g.expr, mod_id, item_env),
      | Expr::Reference(r) => self.collect_expr(&r.expr, mod_id, item_env),
      | Expr::Try(t) => self.collect_expr(&t.expr, mod_id, item_env),
      | Expr::Await(a) => self.collect_expr(&a.base, mod_id, item_env),
      | Expr::Let(l) => self.collect_expr(&l.expr, mod_id, item_env),
      | Expr::Binary(b) => {
        self.collect_expr(&b.left, mod_id, item_env);
        self.collect_expr(&b.right, mod_id, item_env);
      },
      | Expr::Assign(a) => {
        self.collect_expr(&a.left, mod_id, item_env);
        self.collect_expr(&a.right, mod_id, item_env);
      },
      | Expr::Tuple(t) => t.elems.iter().for_each(|e| self.collect_expr(e, mod_id, item_env)),
      | Expr::Array(a) => a.elems.iter().for_each(|e| self.collect_expr(e, mod_id, item_env)),
      | Expr::Return(r) => {
        if let Some(inner) = &r.expr {
          self.collect_expr(inner, mod_id, item_env);
        }
      },
      | _ => {},
    }
  }

  #[allow(clippy::too_many_arguments)]
  fn register_fn(
    &mut self,
    name: String,
    owner: Option<String>,
    mod_id: ModId,
    sig: &'a Signature,
    block: &'a Block,
    is_mod_free: bool,
    item_env: ScopeEnv,
  ) -> FnId {
    let id = self.fns.len();
    let return_type = unwrap_return(&sig.output, owner.as_deref());
    if is_mod_free {
      self.module_free_fns.entry((mod_id, name.clone())).or_default().push(id);
    }
    self.fns.push(FnInfo { id, name, owner, mod_id, return_type, sig, block, item_env });
    id
  }

  fn collect_use_aliases(&mut self, tree: &UseTree) {
    match tree {
      | UseTree::Path(p) => self.collect_use_aliases(&p.tree),
      | UseTree::Group(g) => g.items.iter().for_each(|item| self.collect_use_aliases(item)),
      | UseTree::Rename(r) => {
        let orig = r.ident.to_string();
        let alias = r.rename.to_string();
        if WAIT_NAMES.contains(&orig.as_str()) {
          self.effective_waits.insert(alias.clone());
        }
        if orig == "Instant" {
          self.instant_names.insert(alias);
        }
      },
      | UseTree::Name(_) | UseTree::Glob(_) => {},
    }
  }

  fn unique_return(&self, ids: &[FnId]) -> Option<String> {
    if ids.is_empty() {
      return None;
    }
    let mut found: Option<&str> = None;
    for &id in ids {
      let ret = self.fns[id].return_type.as_deref()?;
      match found {
        | None => found = Some(ret),
        | Some(prev) if prev != ret => return None,
        | Some(_) => {},
      }
    }
    found.map(ToString::to_string)
  }
}

struct BodyWalker<'a, 'b> {
  index: &'b FileIndex<'a>,
  current: &'b FnInfo<'a>,
  is_wall_clock: bool,
  edges: Vec<FnId>,
  candidates: &'b mut Vec<CandidateCall>,
  manual_sites: &'b mut Vec<(usize, usize)>,
}

impl<'a, 'b> BodyWalker<'a, 'b> {
  fn walk_block(&mut self, block: &Block, parent_env: &ScopeEnv) {
    let mut env = parent_env.clone();
    env.bind_clock_block(block);
    let mut block_fns: HashMap<String, Vec<FnId>> = HashMap::new();
    for stmt in &block.stmts {
      if let Stmt::Item(Item::Use(item_use)) = stmt {
        bind_use_tree(&item_use.tree, &mut env);
      } else if let Stmt::Item(Item::Fn(item_fn)) = stmt {
        match self.index.fn_ids_by_ptr.get(&(std::ptr::from_ref(item_fn) as usize)) {
          | Some(&id) => block_fns.entry(item_fn.sig.ident.to_string()).or_default().push(id),
          | None => {
            env.bindings.insert(item_fn.sig.ident.to_string(), None);
          },
        }
      }
    }
    for (name, ids) in block_fns {
      env.local_free_fns.insert(name, ids);
    }

    for stmt in &block.stmts {
      match stmt {
        | Stmt::Local(local) => {
          let resolved_init = local.init.as_ref().and_then(|init| {
            self.walk_expr(&init.expr, &env);
            if let Some((_, diverge)) = &init.diverge {
              self.walk_expr(diverge, &env);
            }
            self.resolve_expr_type(&init.expr, &env)
          });
          bind_local_pat(&local.pat, resolved_init, self.current.owner.as_deref(), &mut env);
          if env.imports_manual_time
            && !is_conditional(&local.attrs)
            && let Some(name) = manual_clock_binding(local)
          {
            env.manual_clocks.insert(name);
          }
        },
        | Stmt::Item(_) => {},
        | Stmt::Expr(expr, _) => self.walk_expr(expr, &env),
        | Stmt::Macro(stmt_mac) => self.walk_macro(&stmt_mac.mac, &env),
      }
    }
  }

  fn walk_macro(&mut self, mac: &Macro, env: &ScopeEnv) {
    let transparent =
      mac.path.segments.last().is_some_and(|seg| TRANSPARENT_MACROS.contains(&seg.ident.to_string().as_str()));
    match mac.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) {
      | Ok(exprs) if transparent => {
        for expr in &exprs {
          self.walk_expr(expr, env);
        }
      },
      | _ => self.is_wall_clock = true,
    }
  }

  fn walk_expr(&mut self, expr: &Expr, env: &ScopeEnv) {
    match expr {
      | Expr::Block(b) => self.walk_block(&b.block, env),
      | Expr::Async(a) => self.walk_block(&a.block, env),
      | Expr::Unsafe(u) => self.walk_block(&u.block, env),
      | Expr::Loop(l) => self.walk_block(&l.body, env),
      | Expr::ForLoop(fl) => {
        self.walk_expr(&fl.expr, env);
        let mut child = env.clone();
        bind_pat_unknown(&fl.pat, &mut child);
        self.walk_block(&fl.body, &child);
      },
      | Expr::While(w) => {
        let mut child = env.clone();
        self.walk_cond(&w.cond, env, &mut child);
        self.walk_block(&w.body, &child);
      },
      | Expr::If(i) => {
        let mut then_env = env.clone();
        self.walk_cond(&i.cond, env, &mut then_env);
        self.walk_block(&i.then_branch, &then_env);
        if let Some((_, else_expr)) = &i.else_branch {
          self.walk_expr(else_expr, env);
        }
      },
      | Expr::Match(m) => {
        self.walk_expr(&m.expr, env);
        for arm in &m.arms {
          let mut arm_env = env.clone();
          bind_pat_unknown(&arm.pat, &mut arm_env);
          if let Some((_, guard)) = &arm.guard {
            self.walk_cond(guard, env, &mut arm_env);
          }
          self.walk_expr(&arm.body, &arm_env);
        }
      },
      | Expr::Closure(c) => {
        let mut child = env.clone();
        for pat in &c.inputs {
          bind_local_pat(pat, None, self.current.owner.as_deref(), &mut child);
        }
        self.walk_expr(&c.body, &child);
      },
      | Expr::MethodCall(mc) => {
        self.walk_expr(&mc.receiver, env);
        for arg in &mc.args {
          self.walk_expr(arg, env);
        }
        let name = mc.method.to_string();
        if name == "expect_no_message_for" && mc.args.len() == 2 {
          if let Expr::Path(receiver) = mc.receiver.as_ref()
            && receiver.qself.is_none()
            && receiver.path.get_ident().is_some_and(|id| env.manual_clocks.contains(&id.unraw().to_string()))
          {
            let loc = mc.method.span().start();
            self.manual_sites.push((loc.line, loc.column));
          } else {
            self.is_wall_clock = true;
          }
          return;
        }
        if name == "elapsed" {
          self.is_wall_clock = true;
          return;
        }
        let targets = self
          .resolve_expr_type(&mc.receiver, env)
          .and_then(|ty| self.index.methods.get(&(self.current.mod_id, ty, name.clone())))
          .cloned()
          .unwrap_or_default();
        self.record_call(&name, mc.method.span().start(), targets);
      },
      | Expr::Call(call) => {
        for arg in &call.args {
          self.walk_expr(arg, env);
        }
        if let Expr::Path(ep) = call.func.as_ref() {
          self.handle_path_call(ep.qself.as_ref(), &ep.path, env);
        } else {
          self.walk_expr(&call.func, env);
        }
      },
      | Expr::Path(ep) => {
        self.handle_path_value(ep.qself.as_ref(), &ep.path);
      },
      | Expr::Macro(expr_mac) => self.walk_macro(&expr_mac.mac, env),
      | _ => self.walk_operand_expr(expr, env),
    }
  }

  fn walk_operand_expr(&mut self, expr: &Expr, env: &ScopeEnv) {
    match expr {
      | Expr::Paren(p) => self.walk_expr(&p.expr, env),
      | Expr::Group(g) => self.walk_expr(&g.expr, env),
      | Expr::Reference(r) => self.walk_expr(&r.expr, env),
      | Expr::Unary(u) => self.walk_expr(&u.expr, env),
      | Expr::Try(t) => self.walk_expr(&t.expr, env),
      | Expr::Await(a) => self.walk_expr(&a.base, env),
      | Expr::Cast(c) => self.walk_expr(&c.expr, env),
      | Expr::Field(f) => self.walk_expr(&f.base, env),
      | Expr::Index(i) => {
        self.walk_expr(&i.expr, env);
        self.walk_expr(&i.index, env);
      },
      | Expr::Binary(b) => {
        self.walk_expr(&b.left, env);
        self.walk_expr(&b.right, env);
      },
      | Expr::Assign(a) => {
        self.walk_expr(&a.left, env);
        self.walk_expr(&a.right, env);
      },
      | Expr::Tuple(t) => t.elems.iter().for_each(|e| self.walk_expr(e, env)),
      | Expr::Array(a) => a.elems.iter().for_each(|e| self.walk_expr(e, env)),
      | Expr::Repeat(r) => {
        self.walk_expr(&r.expr, env);
        self.walk_expr(&r.len, env);
      },
      | Expr::Struct(s) => {
        s.fields.iter().for_each(|f| self.walk_expr(&f.expr, env));
        if let Some(rest) = &s.rest {
          self.walk_expr(rest, env);
        }
      },
      | Expr::Return(r) => {
        if let Some(inner) = &r.expr {
          self.walk_expr(inner, env);
        }
      },
      | Expr::Break(b) => {
        if let Some(inner) = &b.expr {
          self.walk_expr(inner, env);
        }
      },
      | Expr::Let(l) => self.walk_expr(&l.expr, env),
      | Expr::Range(r) => {
        if let Some(start) = &r.start {
          self.walk_expr(start, env);
        }
        if let Some(end) = &r.end {
          self.walk_expr(end, env);
        }
      },
      | Expr::Const(c) => self.walk_block(&c.block, env),
      | Expr::TryBlock(t) => self.walk_block(&t.block, env),
      | Expr::RawAddr(r) => self.walk_expr(&r.expr, env),
      | Expr::Yield(y) => {
        if let Some(inner) = &y.expr {
          self.walk_expr(inner, env);
        }
      },
      | Expr::Lit(_) | Expr::Continue(_) | Expr::Infer(_) => {},
      | _ => self.is_wall_clock = true,
    }
  }

  fn walk_cond(&mut self, cond: &Expr, outer: &ScopeEnv, then_env: &mut ScopeEnv) {
    match cond {
      | Expr::Let(el) => {
        self.walk_expr(&el.expr, then_env);
        bind_pat_unknown(&el.pat, then_env);
      },
      | Expr::Binary(b) if matches!(b.op, syn::BinOp::And(_)) => {
        self.walk_cond(&b.left, outer, then_env);
        self.walk_cond(&b.right, outer, then_env);
      },
      | Expr::Paren(p) => self.walk_cond(&p.expr, outer, then_env),
      | _ => self.walk_expr(cond, then_env),
    }
  }

  fn handle_path_call(&mut self, qself: Option<&QSelf>, path: &Path, env: &ScopeEnv) {
    let Some(last) = path.segments.last() else {
      return;
    };
    let name = last.ident.to_string();
    let segs: Vec<String> = path.segments.iter().map(|s| s.ident.to_string()).collect();
    if let Some(qs) = qself {
      let targets = unwrap_type(&qs.ty, self.current.owner.as_deref())
        .and_then(|ty| self.index.methods.get(&(self.current.mod_id, ty, name.clone())))
        .cloned()
        .unwrap_or_default();
      self.record_call(&name, last.ident.span().start(), targets);
      return;
    }
    if segs.len() >= 2 && name == "now" && self.index.instant_names.contains(&segs[segs.len() - 2]) {
      self.is_wall_clock = true;
      return;
    }
    let targets = if segs.len() == 1 {
      if env.bindings.contains_key(&name) || env.has_glob_use {
        Vec::new()
      } else if let Some(local) = env.local_free_fns.get(&name) {
        local.clone()
      } else {
        self.index.module_free_fns.get(&(self.current.mod_id, name.clone())).cloned().unwrap_or_default()
      }
    } else {
      self.resolve_local_path(&segs)
    };
    self.record_call(&name, last.ident.span().start(), targets);
  }

  fn handle_path_value(&mut self, qself: Option<&QSelf>, path: &Path) {
    let segs: Vec<String> = path.segments.iter().map(|s| s.ident.to_string()).collect();
    let Some(name) = segs.last() else {
      return;
    };
    if let Some(qs) = qself {
      if !self.index.effective_waits.contains(name) {
        return;
      }
      let targets = unwrap_type(&qs.ty, self.current.owner.as_deref())
        .and_then(|ty| self.index.methods.get(&(self.current.mod_id, ty, name.clone())))
        .cloned()
        .unwrap_or_default();
      if targets.is_empty() {
        self.is_wall_clock = true;
      } else {
        self.edges.extend(targets);
      }
      return;
    }
    if segs.len() < 2 {
      return;
    }
    if name == "now" && self.index.instant_names.contains(&segs[segs.len() - 2]) {
      self.is_wall_clock = true;
      return;
    }
    if !self.index.effective_waits.contains(name) {
      return;
    }
    let targets = self.resolve_local_path(&segs);
    if targets.is_empty() {
      self.is_wall_clock = true;
    } else {
      self.edges.extend(targets);
    }
  }

  fn resolve_local_path(&self, segs: &[String]) -> Vec<FnId> {
    if segs.len() < 2 {
      return Vec::new();
    }
    let mut cur_mod = self.current.mod_id;
    let mut idx = 0;
    while idx + 1 < segs.len() {
      let seg = segs[idx].as_str();
      if seg == "self" {
        idx += 1;
      } else if seg == "super" {
        let Some(&parent) = self.index.parent_mod.get(&cur_mod) else {
          return Vec::new();
        };
        cur_mod = parent;
        idx += 1;
      } else if seg == "crate" {
        cur_mod = 0;
        idx += 1;
      } else if let Some(&child) = self.index.child_mods.get(&(cur_mod, seg.to_string())) {
        cur_mod = child;
        idx += 1;
      } else {
        break;
      }
    }
    match &segs[idx..] {
      | [func] => self.index.module_free_fns.get(&(cur_mod, func.clone())).cloned().unwrap_or_default(),
      | [owner_seg, func] => {
        let owner = if owner_seg == "Self" { self.current.owner.clone() } else { Some(owner_seg.clone()) };
        owner.and_then(|ty| self.index.methods.get(&(cur_mod, ty, func.clone()))).cloned().unwrap_or_default()
      },
      | _ => Vec::new(),
    }
  }

  fn record_call(&mut self, name: &str, loc: proc_macro2::LineColumn, targets: Vec<FnId>) {
    if !targets.is_empty() {
      self.edges.extend(&targets);
      if WAIT_NAMES.contains(&name) {
        self.candidates.push(CandidateCall { line: loc.line, col: loc.column, targets });
      }
    } else if self.index.effective_waits.contains(name) {
      self.is_wall_clock = true;
    }
  }

  fn resolve_expr_type(&self, expr: &Expr, env: &ScopeEnv) -> Option<String> {
    match expr {
      | Expr::Paren(p) => self.resolve_expr_type(&p.expr, env),
      | Expr::Group(g) => self.resolve_expr_type(&g.expr, env),
      | Expr::Reference(r) => self.resolve_expr_type(&r.expr, env),
      | Expr::Try(t) => self.resolve_expr_type(&t.expr, env),
      | Expr::Unary(u) if matches!(u.op, syn::UnOp::Deref(_)) => self.resolve_expr_type(&u.expr, env),
      | Expr::Path(ep) => {
        if ep.path.segments.len() != 1 {
          return None;
        }
        let ident = ep.path.segments[0].ident.to_string();
        if ident == "self" {
          return self.current.owner.clone();
        }
        if let Some(bound) = env.bindings.get(&ident) {
          return bound.clone();
        }
        self.index.known_types.contains(&(self.current.mod_id, ident.clone())).then_some(ident)
      },
      | Expr::Struct(s) => unwrap_path(&s.path, self.current.owner.as_deref()),
      | Expr::Field(f) => {
        let recv_ty = self.resolve_expr_type(&f.base, env)?;
        let syn::Member::Named(ident) = &f.member else {
          return None;
        };
        self.index.struct_fields.get(&(self.current.mod_id, recv_ty, ident.to_string())).cloned()
      },
      | Expr::MethodCall(mc) => {
        let recv_ty = self.resolve_expr_type(&mc.receiver, env)?;
        let method = mc.method.to_string();
        if let Some(ids) = self.index.methods.get(&(self.current.mod_id, recv_ty.clone(), method.clone())) {
          return self.index.unique_return(ids);
        }
        PASSTHROUGH_METHODS.contains(&method.as_str()).then_some(recv_ty)
      },
      | Expr::Call(call) => {
        let Expr::Path(ep) = call.func.as_ref() else {
          return None;
        };
        let segs: Vec<String> = ep.path.segments.iter().map(|s| s.ident.to_string()).collect();
        if let Some(qs) = &ep.qself {
          let func = segs.last()?;
          let owner = unwrap_type(&qs.ty, self.current.owner.as_deref())?;
          let ids = self.index.methods.get(&(self.current.mod_id, owner, func.clone()))?;
          return self.index.unique_return(ids);
        }
        if segs.len() >= 2 && segs[segs.len() - 1] == "clone" && matches!(segs[segs.len() - 2].as_str(), "Arc" | "Rc") {
          return call.args.first().and_then(|arg| self.resolve_expr_type(arg, env));
        }
        if segs.len() == 1 {
          let name = &segs[0];
          if env.bindings.contains_key(name) || env.has_glob_use {
            return None;
          }
          if let Some(local) = env.local_free_fns.get(name) {
            return self.index.unique_return(local);
          }
          if let Some(mod_fns) = self.index.module_free_fns.get(&(self.current.mod_id, name.clone())) {
            return self.index.unique_return(mod_fns);
          }
          return self.index.known_types.contains(&(self.current.mod_id, name.clone())).then(|| name.clone());
        }
        let ids = self.resolve_local_path(&segs);
        self.index.unique_return(&ids)
      },
      | _ => None,
    }
  }
}

fn unwrap_return(output: &ReturnType, self_type: Option<&str>) -> Option<String> {
  match output {
    | ReturnType::Default => None,
    | ReturnType::Type(_, ty) => unwrap_type(ty, self_type),
  }
}

fn unwrap_type(ty: &Type, self_type: Option<&str>) -> Option<String> {
  match ty {
    | Type::Reference(r) => unwrap_type(&r.elem, self_type),
    | Type::Ptr(p) => unwrap_type(&p.elem, self_type),
    | Type::Paren(p) => unwrap_type(&p.elem, self_type),
    | Type::Group(g) => unwrap_type(&g.elem, self_type),
    | Type::Path(tp) if tp.qself.is_none() => unwrap_path(&tp.path, self_type),
    | _ => None,
  }
}

fn unwrap_path(path: &Path, self_type: Option<&str>) -> Option<String> {
  let last = path.segments.last()?;
  let base = last.ident.to_string();
  if WRAPPER_TYPES.contains(&base.as_str())
    && let PathArguments::AngleBracketed(args) = &last.arguments
  {
    for arg in &args.args {
      if let GenericArgument::Type(inner) = arg {
        return unwrap_type(inner, self_type);
      }
    }
    return None;
  }
  if path.segments.len() > 1 && !(path.segments.len() == 2 && path.segments[0].ident == "self") {
    return None;
  }
  if base == "Self" {
    return self_type.map(ToString::to_string);
  }
  Some(base)
}

fn bind_sig_inputs(sig: &Signature, owner: Option<&str>, env: &mut ScopeEnv) {
  for input in &sig.inputs {
    if let syn::FnArg::Typed(pat_ty) = input {
      if let Pat::Ident(pi) = pat_ty.pat.as_ref() {
        env.bindings.insert(pi.ident.to_string(), unwrap_type(&pat_ty.ty, owner));
      } else {
        bind_pat_unknown(&pat_ty.pat, env);
      }
    }
  }
}

fn manual_clock_binding(local: &syn::Local) -> Option<String> {
  let Pat::Ident(binding) = &local.pat else { return None };
  if binding.mutability.is_some() || binding.by_ref.is_some() || binding.subpat.is_some() {
    return None;
  }
  let Expr::Call(call) = local.init.as_ref()?.expr.as_ref() else { return None };
  let Expr::Path(path) = call.func.as_ref() else { return None };
  (path.qself.is_none()
    && path.path.leading_colon.is_none()
    && call.args.len() == 1
    && path.path.segments.iter().map(|segment| segment.ident.to_string()).eq(["ManualTime", "from_system"]))
  .then(|| binding.ident.unraw().to_string())
}

fn bind_local_pat(pat: &Pat, inferred: Option<String>, owner: Option<&str>, env: &mut ScopeEnv) {
  bind_pat_unknown(pat, env);
  match pat {
    | Pat::Type(pt) => {
      if let Pat::Ident(pi) = pt.pat.as_ref() {
        env.bindings.insert(pi.ident.to_string(), unwrap_type(&pt.ty, owner));
      }
    },
    | Pat::Ident(pi) => {
      env.bindings.insert(pi.ident.to_string(), inferred);
    },
    | _ => {},
  }
}

fn bind_pat_unknown(pat: &Pat, env: &mut ScopeEnv) {
  match pat {
    | Pat::Ident(pi) => {
      env.manual_clocks.remove(&pi.ident.unraw().to_string());
      env.bindings.insert(pi.ident.to_string(), None);
      if let Some((_, sub)) = &pi.subpat {
        bind_pat_unknown(sub, env);
      }
    },
    // An opaque pattern can introduce bindings that are invisible before expansion.
    | Pat::Macro(_) => env.manual_clocks.clear(),
    | Pat::Tuple(t) => t.elems.iter().for_each(|p| bind_pat_unknown(p, env)),
    | Pat::TupleStruct(ts) => ts.elems.iter().for_each(|p| bind_pat_unknown(p, env)),
    | Pat::Struct(s) => s.fields.iter().for_each(|f| bind_pat_unknown(&f.pat, env)),
    | Pat::Slice(s) => s.elems.iter().for_each(|p| bind_pat_unknown(p, env)),
    | Pat::Or(o) => o.cases.iter().for_each(|p| bind_pat_unknown(p, env)),
    | Pat::Reference(r) => bind_pat_unknown(&r.pat, env),
    | Pat::Paren(p) => bind_pat_unknown(&p.pat, env),
    | Pat::Type(t) => bind_pat_unknown(&t.pat, env),
    | _ => {},
  }
}

fn bind_use_tree(tree: &UseTree, env: &mut ScopeEnv) {
  match tree {
    | UseTree::Path(p) => bind_use_tree(&p.tree, env),
    | UseTree::Group(g) => g.items.iter().for_each(|item| bind_use_tree(item, env)),
    | UseTree::Name(n) => {
      env.bindings.insert(n.ident.to_string(), None);
    },
    | UseTree::Rename(r) => {
      env.bindings.insert(r.rename.to_string(), None);
    },
    | UseTree::Glob(_) => {
      env.has_glob_use = true;
    },
  }
}
