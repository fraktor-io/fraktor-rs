// SPDX-License-Identifier: Apache-2.0
//! Reads what a replay source compiles and names: the files it pulls in through `mod` and
//! `#[path]`, the crate names it uses as a path root, and every other path segment or method it
//! names; and which items of a library crate are hidden from its public API. Comments and string
//! literals are not code, so the reader works on tokens.

use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::{Component, Path, PathBuf},
  str::FromStr,
};

use proc_macro2::{Delimiter, Spacing, TokenStream, TokenTree};
use syn::{Attribute, ImplItem, Item, TraitItem, Visibility};

/// What one replay compiles and names.
pub struct Reach {
  /// The repository-relative files its test crate compiles from this replay, the source first.
  pub files:    Vec<String>,
  /// Crate names used as a path root: `name::`, `::name::`, `use name`, `extern crate name`.
  pub roots:    BTreeSet<String>,
  /// Every name used as a path segment after `::`, as an item of a `use` tree, or after `.`.
  pub segments: BTreeSet<String>,
}

/// A `mod name;` declaration, with its `#[path]` and the inline modules around it.
struct ModuleDecl {
  name:   String,
  path:   Option<String>,
  inline: Vec<String>,
}

#[derive(Default)]
struct Scan {
  roots:    BTreeSet<String>,
  segments: BTreeSet<String>,
  modules:  Vec<ModuleDecl>,
  /// Forms that pull in code this reader does not follow, so a replay using one is rejected.
  unread:   Vec<&'static str>,
}

/// `cfg_attr(<predicate>, ..., path = "...")`, which loads a module file only under a cfg.
fn conditional_path(group: &TokenStream) -> bool {
  let tokens: Vec<TokenTree> = group.clone().into_iter().collect();
  let [TokenTree::Ident(name), TokenTree::Group(args)] = tokens.as_slice() else { return false };
  let args: Vec<TokenTree> = args.stream().into_iter().collect();
  name == "cfg_attr"
    && args
      .windows(2)
      .any(|pair| matches!(pair, [TokenTree::Ident(key), TokenTree::Punct(eq)] if key == "path" && eq.as_char() == '='))
}

fn punct(tree: Option<&TokenTree>, ch: char) -> bool {
  matches!(tree, Some(TokenTree::Punct(p)) if p.as_char() == ch)
}

fn ident(tree: Option<&TokenTree>) -> Option<String> {
  match tree {
    | Some(TokenTree::Ident(name)) => Some(name.to_string()),
    | _ => None,
  }
}

/// `::` ends just before `list[i]`.
fn separator_before(list: &[TokenTree], i: usize) -> bool {
  i >= 2
    && punct(list.get(i - 1), ':')
    && matches!(&list[i - 2], TokenTree::Punct(p) if p.as_char() == ':' && p.spacing() == Spacing::Joint)
}

/// `::` starts just after `list[i]`.
fn separator_after(list: &[TokenTree], i: usize) -> bool {
  matches!(list.get(i + 1), Some(TokenTree::Punct(p)) if p.as_char() == ':' && p.spacing() == Spacing::Joint)
    && punct(list.get(i + 2), ':')
}

/// Keywords after which `::` starts a path at the extern prelude.
const BEFORE_A_PATH: [&str; 20] = [
  "as", "break", "const", "dyn", "else", "for", "if", "impl", "in", "let", "match", "move", "mut", "pub", "ref",
  "return", "static", "type", "use", "where",
];

/// The `::` before `list[i]` follows nothing a path could continue from.
fn leading_separator(list: &[TokenTree], i: usize) -> bool {
  let continues = match i.checked_sub(3).and_then(|j| list.get(j)) {
    | Some(TokenTree::Ident(name)) => !BEFORE_A_PATH.contains(&name.to_string().as_str()),
    | Some(TokenTree::Punct(p)) => p.as_char() == '>',
    | _ => false,
  };
  separator_before(list, i) && !continues
}

/// `path = "<file>"`, the body of a `#[path]` attribute.
fn path_attribute(group: &TokenStream) -> Option<String> {
  let tokens: Vec<TokenTree> = group.clone().into_iter().collect();
  match tokens.as_slice() {
    | [TokenTree::Ident(name), TokenTree::Punct(eq), TokenTree::Literal(file)]
      if name == "path" && eq.as_char() == '=' =>
    {
      Some(file.to_string().trim_matches('"').to_owned())
    },
    | _ => None,
  }
}

/// `in_use`: inside a `use` statement. `continues`: a group of a `use` tree after `::`, whose
/// names are segments of the path before it.
fn scan(list: &[TokenTree], inline: &[String], in_use: bool, continues: bool, out: &mut Scan) {
  let mut use_stmt = in_use;
  let mut path_attr: Option<String> = None;
  for (i, tree) in list.iter().enumerate() {
    match tree {
      | TokenTree::Ident(name) => {
        let name = name.to_string();
        let after_dot = punct(i.checked_sub(1).and_then(|j| list.get(j)), '.');
        let after_separator = separator_before(list, i);
        let previous = i.checked_sub(1).and_then(|j| ident(list.get(j)));
        let opens_path = separator_after(list, i) || matches!(previous.as_deref(), Some("use" | "crate"));
        let root = !after_dot && if after_separator { leading_separator(list, i) } else { !continues && opens_path };
        if root {
          out.roots.insert(name.clone());
        }
        if after_separator || use_stmt || after_dot {
          out.segments.insert(name.clone());
        }
        if name == "use" {
          use_stmt = true;
        }
        if name == "include" && punct(list.get(i + 1), '!') {
          out.unread.push("`include!`");
        }
        if previous.as_deref() == Some("mod") && punct(list.get(i + 1), ';') {
          out.modules.push(ModuleDecl { name, path: path_attr.take(), inline: inline.to_vec() });
        }
      },
      | TokenTree::Punct(p) if p.as_char() == ';' => {
        use_stmt = in_use;
        path_attr = None;
      },
      | TokenTree::Punct(_) | TokenTree::Literal(_) => {},
      | TokenTree::Group(group) => {
        let before = |back: usize| i.checked_sub(back).and_then(|j| list.get(j));
        let attribute = group.delimiter() == Delimiter::Bracket
          && (punct(before(1), '#') || (punct(before(1), '!') && punct(before(2), '#')));
        if attribute {
          if let Some(file) = path_attribute(&group.stream()) {
            path_attr = Some(file);
          }
          if conditional_path(&group.stream()) {
            out.unread.push("`#[cfg_attr(..., path = ...)]`");
          }
          continue;
        }
        let body: Vec<TokenTree> = group.stream().into_iter().collect();
        let module =
          (i >= 2 && ident(list.get(i - 2)).as_deref() == Some("mod")).then(|| ident(list.get(i - 1))).flatten();
        let mut nested = inline.to_vec();
        nested.extend(module);
        let in_tree = use_stmt && group.delimiter() == Delimiter::Brace;
        scan(&body, &nested, in_tree, in_tree && separator_before(list, i), out);
        if group.delimiter() == Delimiter::Brace {
          path_attr = None;
        }
      },
    }
  }
}

fn tokens(path: &str, text: &str) -> Result<Vec<TokenTree>, String> {
  TokenStream::from_str(text).map(|stream| stream.into_iter().collect()).map_err(|err| format!("{path}: {err}"))
}

/// `a/./b/../c` as `a/c`, without touching the file system.
fn normalize(path: &Path) -> PathBuf {
  let mut out = PathBuf::new();
  for part in path.components() {
    match part {
      | Component::CurDir => {},
      | Component::ParentDir => {
        out.pop();
      },
      | other => out.push(other),
    }
  }
  out
}

/// The files a `mod` declaration in `file` may load, as `rustc` resolves them.
fn candidates(file: &Path, crate_root: bool, decl: &ModuleDecl) -> Vec<PathBuf> {
  let parent = file.parent().unwrap_or(Path::new(""));
  let owns_directory = crate_root || file.file_name().is_some_and(|name| name == "mod.rs");
  let mut directory =
    if owns_directory { parent.to_path_buf() } else { parent.join(file.file_stem().unwrap_or_default()) };
  match &decl.path {
    | Some(path) if decl.inline.is_empty() => vec![normalize(&parent.join(path))],
    | Some(path) => {
      directory.extend(&decl.inline);
      vec![normalize(&directory.join(path))]
    },
    | None => {
      directory.extend(&decl.inline);
      vec![directory.join(format!("{}.rs", decl.name)), directory.join(&decl.name).join("mod.rs")]
    },
  }
}

fn relative(path: &Path) -> String {
  path.to_string_lossy().replace('\\', "/")
}

/// Everything the test crate rooted at `source` compiles and names.
pub fn reach(root: &Path, source: &str) -> Result<Reach, String> {
  let mut found = Reach { files: vec![], roots: BTreeSet::new(), segments: BTreeSet::new() };
  let mut queue = vec![(PathBuf::from(source), true)];
  while let Some((file, crate_root)) = queue.pop() {
    let name = relative(&file);
    if found.files.contains(&name) {
      continue;
    }
    let text = fs::read_to_string(root.join(&file)).map_err(|err| format!("{name}: {err}"))?;
    let mut scanned = Scan::default();
    scan(&tokens(&name, &text)?, &[], false, false, &mut scanned);
    if let Some(form) = scanned.unread.first() {
      return Err(format!("{name}: uses {form}, which spec-kind does not follow; use `mod` or `#[path]` instead"));
    }
    found.files.push(name);
    found.roots.extend(scanned.roots);
    found.segments.extend(scanned.segments);
    for decl in &scanned.modules {
      for path in candidates(&file, crate_root, decl) {
        if super::paths::is_file(&root.join(&path))? {
          queue.push((path, false));
          break;
        }
      }
    }
  }
  Ok(found)
}

fn rust_files(directory: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
  for path in super::paths::listing(directory)? {
    match super::paths::entry(&path)? {
      | super::paths::Entry::Directory => rust_files(&path, out)?,
      | super::paths::Entry::File if path.extension().is_some_and(|ext| ext == "rs") => out.push(path),
      | super::paths::Entry::File | super::paths::Entry::Missing => {},
    }
  }
  Ok(())
}

/// The files that a `#[path]` in `<package>/src` pulls into the library, repository-relative.
pub fn included_by_src(root: &Path, package: &Path) -> Result<BTreeMap<String, String>, String> {
  let mut files = vec![];
  rust_files(&root.join(package).join("src"), &mut files)?;
  let mut included = BTreeMap::new();
  for file in files {
    let text = fs::read_to_string(&file).map_err(|err| format!("{}: {err}", file.display()))?;
    if !text.contains("#[path") {
      continue;
    }
    let local = file.strip_prefix(root).unwrap_or(&file).to_path_buf();
    let mut scanned = Scan::default();
    scan(&tokens(&relative(&local), &text)?, &[], false, false, &mut scanned);
    let crate_root = local.file_name().is_some_and(|name| name == "lib.rs" || name == "main.rs");
    for decl in scanned.modules.iter().filter(|decl| decl.path.is_some()) {
      for target in candidates(&local, crate_root, decl) {
        included.insert(relative(&target), relative(&local));
      }
    }
  }
  Ok(included)
}

/// `#[doc(hidden)]`, or a `#[cfg(...)]` that needs the `test-support` feature.
fn hidden(attrs: &[Attribute]) -> bool {
  attrs.iter().any(|attr| {
    let Ok(list) = attr.meta.require_list() else { return false };
    let body = list.tokens.to_string().replace(' ', "");
    (attr.path().is_ident("doc") && body == "hidden")
      || (attr.path().is_ident("cfg") && body.contains("feature=\"test-support\"") && !body.contains("not("))
  })
}

/// The names one library declares: hidden modules and module-level items, hidden associated
/// items, and visible associated or free `pub fn`s.
#[derive(Default)]
struct Declared {
  items:      BTreeSet<String>,
  associated: BTreeSet<String>,
  visible:    BTreeSet<String>,
}

fn public(vis: &Visibility) -> bool {
  matches!(vis, Visibility::Public(_))
}

fn declared_items(items: &[Item], out: &mut Declared) {
  for item in items {
    let (attrs, name) = match item {
      | Item::Const(i) => (&i.attrs, Some(&i.ident)),
      | Item::Enum(i) => (&i.attrs, Some(&i.ident)),
      | Item::Fn(i) => (&i.attrs, Some(&i.sig.ident)),
      | Item::Mod(i) => (&i.attrs, Some(&i.ident)),
      | Item::Static(i) => (&i.attrs, Some(&i.ident)),
      | Item::Struct(i) => (&i.attrs, Some(&i.ident)),
      | Item::Trait(i) => (&i.attrs, Some(&i.ident)),
      | Item::Type(i) => (&i.attrs, Some(&i.ident)),
      | Item::Union(i) => (&i.attrs, Some(&i.ident)),
      | Item::Macro(i) => (&i.attrs, i.ident.as_ref()),
      | Item::Impl(i) => (&i.attrs, None),
      | _ => continue,
    };
    let item_hidden = hidden(attrs);
    if let Some(name) = name.filter(|_| item_hidden) {
      out.items.insert(name.to_string());
    }
    match item {
      | Item::Fn(function) if public(&function.vis) && !item_hidden => {
        out.visible.insert(function.sig.ident.to_string());
      },
      | Item::Mod(module) => {
        declared_items(module.content.as_ref().map(|(_, items)| items.as_slice()).unwrap_or(&[]), out)
      },
      | Item::Impl(block) => {
        for member in &block.items {
          let ImplItem::Fn(method) = member else { continue };
          let name = method.sig.ident.to_string();
          if item_hidden || hidden(&method.attrs) {
            out.associated.insert(name);
          } else if public(&method.vis) {
            out.visible.insert(name);
          }
        }
      },
      | Item::Trait(tr) => {
        for member in &tr.items {
          let TraitItem::Fn(method) = member else { continue };
          let name = method.sig.ident.to_string();
          if item_hidden || hidden(&method.attrs) {
            out.associated.insert(name);
          } else {
            out.visible.insert(name);
          }
        }
      },
      | _ => {},
    }
  }
}

/// The non-test sources under `<package>/src`, parsed.
fn parsed_sources(root: &Path, package: &Path) -> Result<Vec<syn::File>, String> {
  let mut files = vec![];
  rust_files(&root.join(package).join("src"), &mut files)?;
  let mut parsed = vec![];
  for file in files {
    if file.file_name().is_some_and(|name| name.to_string_lossy().ends_with("_test.rs")) {
      continue;
    }
    let text = fs::read_to_string(&file).map_err(|err| format!("{}: {err}", file.display()))?;
    parsed.push(syn::parse_file(&text).map_err(|err| format!("{}: {err}", file.display()))?);
  }
  Ok(parsed)
}

/// The hidden names of each library crate: its modules and module-level items that rustdoc
/// hides or the `test-support` feature gates, and its hidden methods whose name no library crate
/// defines as a visible `pub fn` or trait method. A replay that names one is white-box even from
/// an external test crate. A method name with a visible definition somewhere is ambiguous without
/// types (`resolve_actor_ref`), so it does not count; renaming the hidden method makes it count.
pub fn hidden_names(
  root: &Path,
  libraries: &BTreeMap<String, PathBuf>,
) -> Result<BTreeMap<String, BTreeSet<String>>, String> {
  let mut declared = BTreeMap::new();
  for (package, directory) in libraries {
    let mut found = Declared::default();
    for file in parsed_sources(root, directory)? {
      declared_items(&file.items, &mut found);
    }
    declared.insert(package.clone(), found);
  }
  let visible: BTreeSet<&String> = declared.values().flat_map(|found| &found.visible).collect();
  Ok(
    declared
      .iter()
      .map(|(package, found)| {
        let methods = found.associated.iter().filter(|name| !visible.contains(name));
        (package.clone(), found.items.iter().chain(methods).cloned().collect())
      })
      .collect(),
  )
}
