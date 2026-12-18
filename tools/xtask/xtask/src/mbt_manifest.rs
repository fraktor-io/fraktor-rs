// SPDX-License-Identifier: Apache-2.0
//! `mbt-manifest <root>` (#1325): an MBT registration that names a `manifest`
//! must name the package that compiles its replay. Starting at the root file
//! `cargo metadata` reports for the registered `target` of that manifest, the `::` segments of
//! `test` are followed as `mod` declarations (`#[path]`, inline modules and the default
//! `x.rs` / `x/mod.rs` files); the file they end in must be the registered
//! `source`. A manifest of another package (such as an enclosing workspace
//! root) has no such target, or reaches another file.
use std::{
  cell::RefCell,
  collections::BTreeMap,
  env, fs,
  path::{Path, PathBuf},
  process::Command,
  rc::Rc,
};

use serde_json::Value;
use syn::{Attribute, Expr, ExprLit, Item, ItemMod, Lit, Meta};

/// One `manifest` registration under `mbt-replays/`.
struct Registration {
  name:     String,
  manifest: String,
  target:   String,
  test:     String,
  source:   String,
}

/// Cargo's targets per registered manifest, or why the manifest has none.
type Packages = BTreeMap<String, Result<BTreeMap<String, PathBuf>, String>>;

/// Where module resolution stands: the file being read and the directory its child modules live in.
struct Scope {
  file:     PathBuf,
  children: PathBuf,
}

pub fn execute(args: &[String]) -> Result<(), String> {
  let [_, root] = args else {
    return Err("usage: xtask mbt-manifest <repository root>".into());
  };
  enforce(Path::new(root))?;
  println!("ok");
  Ok(())
}

/// Print every registration whose manifest does not compile its source and fail if there is one.
pub fn enforce(root: &Path) -> Result<(), String> {
  let mut violations = vec![];
  let mut packages = Packages::new();
  for registration in registrations(root)? {
    if let Err(reason) = check(root, &registration, &mut packages) {
      violations.push(format!("{}: manifest `{}` {reason}", registration.name, registration.manifest));
    }
  }
  for violation in &violations {
    eprintln!("{violation}");
  }
  if violations.is_empty() {
    return Ok(());
  }
  Err(format!(
    "{} MBT registration(s) name a manifest that does not compile their replay source; name the manifest of the \
     package whose target holds the test (#1325)",
    violations.len()
  ))
}

fn registrations(root: &Path) -> Result<Vec<Registration>, String> {
  let directory = root.join("mbt-replays");
  let mut paths: Vec<_> = fs::read_dir(&directory)
    .map_err(|err| format!("read {}: {err}", directory.display()))?
    .filter_map(|entry| entry.ok().map(|entry| entry.path()))
    .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
    .collect();
  paths.sort();
  let mut found = vec![];
  for path in paths {
    let name = format!("mbt-replays/{}", path.file_name().unwrap_or_default().to_string_lossy());
    let text = fs::read_to_string(&path).map_err(|err| format!("read {name}: {err}"))?;
    let entry: Value = serde_json::from_str(&text).map_err(|err| format!("parse {name}: {err}"))?;
    let field = |key: &str| entry[key].as_str().map(str::to_owned);
    if let (Some(manifest), Some(target), Some(test), Some(source)) =
      (field("manifest"), field("target"), field("test"), field("source"))
    {
      if source.ends_with(".rs") {
        found.push(Registration { name, manifest, target, test, source });
      }
    }
  }
  Ok(found)
}

fn check(root: &Path, registration: &Registration, packages: &mut Packages) -> Result<(), String> {
  let manifest = root.join(&registration.manifest);
  if !packages.contains_key(&registration.manifest) {
    packages.insert(registration.manifest.clone(), targets(&manifest));
  }
  let targets = packages[&registration.manifest].as_ref().map_err(Clone::clone)?;
  let Some(target_root) = targets.get(&registration.target) else {
    return Err(format!("has no target `{}`", registration.target));
  };
  let reached = test_file(target_root, &registration.test)?;
  let source = root.join(&registration.source);
  if same_file(&reached, &source) {
    return Ok(());
  }
  Err(format!(
    "resolves `{}` in target `{}` to `{}`, not the registered source `{}`",
    registration.test,
    registration.target,
    shown(root, &reached),
    registration.source
  ))
}

/// The target names and root files cargo reports for the package of `manifest`, so cargo's own
/// naming, layout and `auto*` discovery rules decide which targets exist.
fn targets(manifest: &Path) -> Result<BTreeMap<String, PathBuf>, String> {
  let output = Command::new(env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
    .args(["metadata", "--no-deps", "--offline", "--format-version", "1", "--manifest-path"])
    .arg(manifest)
    .output()
    .map_err(|err| format!("cannot be read by cargo metadata: {err}"))?;
  if !output.status.success() {
    return Err(format!("cannot be read by cargo metadata: {}", String::from_utf8_lossy(&output.stderr).trim()));
  }
  let metadata: Value =
    serde_json::from_slice(&output.stdout).map_err(|err| format!("has unparsable cargo metadata: {err}"))?;
  let own = manifest.canonicalize().map_err(|err| format!("cannot be resolved: {err}"))?;
  let package = metadata["packages"]
    .as_array()
    .into_iter()
    .flatten()
    .find(|package| package["manifest_path"].as_str().is_some_and(|path| same_file(Path::new(path), &own)))
    .ok_or_else(|| "is not a package manifest".to_owned())?;
  Ok(
    package["targets"]
      .as_array()
      .into_iter()
      .flatten()
      .filter_map(|target| Some((target["name"].as_str()?.to_owned(), PathBuf::from(target["src_path"].as_str()?))))
      .collect(),
  )
}

/// Follow every segment of `test` but the last (the test function) from `root` and return the file
/// it ends in.
fn test_file(root: &Path, test: &str) -> Result<PathBuf, String> {
  let segments: Vec<&str> = test.split("::").collect();
  let modules = &segments[..segments.len().saturating_sub(1)];
  let parent = root.parent().unwrap_or(Path::new(""));
  let mut scope = Scope { file: root.to_path_buf(), children: parent.to_path_buf() };
  let mut items = parse(&scope.file)?;
  let mut inline_depth = 0;
  for segment in modules {
    let Some(module) = items.iter().find_map(|item| match item {
      | Item::Mod(module) if module.ident == segment => Some(module.clone()),
      | _ => None,
    }) else {
      return Err(format!("has no module `{segment}` of `{test}` in `{}`", scope.file.display()));
    };
    let attribute = path_attribute(&module.attrs);
    if let Some((_, inline)) = &module.content {
      scope.children = match attribute {
        | Some(path) => scope.children.join(path),
        | None => scope.children.join(segment),
      };
      items = Rc::new(inline.clone());
      inline_depth += 1;
      continue;
    }
    scope = enter(&scope, &module, attribute, inline_depth)?;
    items = parse(&scope.file)?;
    inline_depth = 0;
  }
  Ok(scope.file)
}

/// The scope of the out-of-line module `module` declared in `scope`.
fn enter(scope: &Scope, module: &ItemMod, attribute: Option<String>, inline_depth: usize) -> Result<Scope, String> {
  let name = module.ident.to_string();
  // A file loaded through `#[path]` keeps its child modules beside it, as a `mod.rs` does.
  let mod_rs = attribute.is_some();
  let file = match attribute {
    // A `#[path]` outside inline modules is relative to the declaring file's directory.
    | Some(path) if inline_depth == 0 => scope.file.parent().unwrap_or(Path::new("")).join(path),
    | Some(path) => scope.children.join(path),
    | None => {
      let flat = scope.children.join(format!("{name}.rs"));
      if flat.is_file() {
        flat
      } else {
        scope.children.join(&name).join("mod.rs")
      }
    },
  };
  let stem = file.file_stem().map(|stem| stem.to_string_lossy().into_owned()).unwrap_or_default();
  let directory = file.parent().unwrap_or(Path::new("")).to_path_buf();
  let children = if mod_rs || stem == "mod" { directory } else { directory.join(stem) };
  Ok(Scope { file, children })
}

/// The items of `file`, parsed once per run: the kernel registrations walk the same module files.
fn parse(file: &Path) -> Result<Rc<Vec<Item>>, String> {
  thread_local! {
    static PARSED: RefCell<BTreeMap<PathBuf, Rc<Vec<Item>>>> = const { RefCell::new(BTreeMap::new()) };
  }
  if let Some(items) = PARSED.with(|parsed| parsed.borrow().get(file).cloned()) {
    return Ok(items);
  }
  let text = fs::read_to_string(file).map_err(|err| format!("reaches unreadable `{}`: {err}", file.display()))?;
  let items = Rc::new(
    syn::parse_file(&text)
      .map(|parsed| parsed.items)
      .map_err(|err| format!("reaches unparsable `{}`: {err}", file.display()))?,
  );
  PARSED.with(|parsed| parsed.borrow_mut().insert(file.to_path_buf(), Rc::clone(&items)));
  Ok(items)
}

fn path_attribute(attributes: &[Attribute]) -> Option<String> {
  attributes.iter().find_map(|attribute| match &attribute.meta {
    | Meta::NameValue(pair) if pair.path.is_ident("path") => match &pair.value {
      | Expr::Lit(ExprLit { lit: Lit::Str(path), .. }) => Some(path.value()),
      | _ => None,
    },
    | _ => None,
  })
}

fn same_file(left: &Path, right: &Path) -> bool {
  match (left.canonicalize(), right.canonicalize()) {
    | (Ok(left), Ok(right)) => left == right,
    | _ => false,
  }
}

fn shown(root: &Path, path: &Path) -> String {
  let canonical = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
  let base = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
  canonical.strip_prefix(&base).unwrap_or(&canonical).display().to_string()
}
