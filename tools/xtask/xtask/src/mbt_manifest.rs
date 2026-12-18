// SPDX-License-Identifier: Apache-2.0
//! `mbt-manifest <root>` (#1325): an MBT registration that names a `manifest`
//! must name the package that compiles its replay. Starting at the root file of
//! the registered `target` in that manifest, the `::` segments of `test` are
//! followed as `mod` declarations (`#[path]`, inline modules and the default
//! `x.rs` / `x/mod.rs` files); the file they end in must be the registered
//! `source`. A manifest of another package (such as an enclosing workspace
//! root) has no such target, or reaches another file.
use std::{
  fs,
  path::{Path, PathBuf},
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
  for registration in registrations(root)? {
    if let Err(reason) = check(root, &registration) {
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

fn check(root: &Path, registration: &Registration) -> Result<(), String> {
  let manifest = root.join(&registration.manifest);
  let text = fs::read_to_string(&manifest).map_err(|err| format!("cannot be read: {err}"))?;
  let table: toml::Table = text.parse().map_err(|err| format!("cannot be parsed: {err}"))?;
  let package = manifest.parent().unwrap_or(root);
  let Some(target_root) = target_root(&table, package, &registration.target) else {
    return Err(format!("has no target `{}`", registration.target));
  };
  let reached = test_file(&target_root, &registration.test)?;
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

/// The root file of the target named `target`: a declared `[lib]`, `[[bin]]` or `[[test]]`, else
/// cargo's default `src/lib.rs`, `src/main.rs`, `src/bin/<name>.rs` or `tests/<name>.rs`.
fn target_root(table: &toml::Table, package: &Path, target: &str) -> Option<PathBuf> {
  let normalized = |name: &str| name.replace('-', "_");
  let package_name = table.get("package").and_then(|p| p.get("name")).and_then(|n| n.as_str()).map(normalized);
  let declared = |section: &str| -> Vec<&toml::Table> {
    match table.get(section) {
      | Some(toml::Value::Table(single)) => vec![single],
      | Some(toml::Value::Array(many)) => many.iter().filter_map(toml::Value::as_table).collect(),
      | _ => vec![],
    }
  };
  for (section, default_dir) in [("lib", "src/lib.rs"), ("bin", "src/bin"), ("test", "tests")] {
    for entry in declared(section) {
      let name = entry.get("name").and_then(|n| n.as_str()).map(normalized).or_else(|| package_name.clone());
      if name.as_deref() != Some(target) {
        continue;
      }
      let path = entry.get("path").and_then(|p| p.as_str()).map(PathBuf::from);
      let default =
        if section == "lib" { PathBuf::from(default_dir) } else { Path::new(default_dir).join(format!("{target}.rs")) };
      return Some(package.join(path.unwrap_or(default)));
    }
  }
  let mut candidates =
    vec![package.join("tests").join(format!("{target}.rs")), package.join("src/bin").join(format!("{target}.rs"))];
  if package_name.as_deref() == Some(target) {
    candidates.extend([package.join("src/lib.rs"), package.join("src/main.rs")]);
  }
  candidates.into_iter().find(|path| path.is_file())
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
      items = inline.clone();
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

fn parse(file: &Path) -> Result<Vec<Item>, String> {
  let text = fs::read_to_string(file).map_err(|err| format!("reaches unreadable `{}`: {err}", file.display()))?;
  syn::parse_file(&text)
    .map(|parsed| parsed.items)
    .map_err(|err| format!("reaches unparsable `{}`: {err}", file.display()))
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
