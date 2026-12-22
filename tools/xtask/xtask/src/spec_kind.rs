// SPDX-License-Identifier: Apache-2.0
//! `spec-kind <root> [--list]` (#1191): every Quint spec declares its kind, and an `interface`
//! spec is replayed only from an external test crate that names library crates under `crates/`.
//! Reading the files is tested; every decision on what they yield is in `spec-kind-domain`
//! (docs/design/spec-kind.md).

use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::{Path, PathBuf},
  process::Command,
};

use serde::Deserialize;
use serde_json::Value;
use spec_kind_domain::{
  header_verdict, hint, package_surface, replay_surface, replay_verdict, Declared, Host, Kind, Package, Remedy, Verdict,
};

use crate::workspace_crates::{load_product_crates, missing_crates, WorkspaceCrate};

#[derive(Deserialize)]
struct Metadata {
  packages: Vec<MetadataPackage>,
  workspace_root: PathBuf,
}

#[derive(Deserialize)]
struct MetadataPackage {
  name: String,
  manifest_path: PathBuf,
  targets: Vec<Target>,
}

#[derive(Deserialize)]
struct Target {
  name: String,
  kind: Vec<String>,
}

struct Replay {
  id: String,
  host: Host,
  /// Why the replay is in-crate, the rest of `replay <id> ...` when it is.
  inside: String,
  /// Every package the replay names, with its class.
  named: BTreeMap<String, Package>,
}

/// The library crates under `crates/` with their repository-relative directories, and the
/// package each crate name of the repository (root workspace and `tools/` workspaces) belongs to.
struct Workspace {
  libraries: BTreeMap<String, PathBuf>,
  imported: BTreeMap<String, String>,
}

fn input(what: impl std::fmt::Display, reason: impl std::fmt::Display) -> String {
  format!("[SPEC_KIND_INPUT] {what}: {reason}")
}

fn code(verdict: Verdict) -> &'static str {
  match verdict {
    | Verdict::Allowed => "ALLOWED",
    | Verdict::InterfaceReplayInCrate => "INTERFACE_REPLAY_IN_CRATE",
    | Verdict::InterfaceReplayOffSurface => "INTERFACE_REPLAY_OFF_SURFACE",
    | Verdict::KindUndeclared => "KIND_UNDECLARED",
  }
}

fn advice(remedy: Remedy) -> &'static str {
  match remedy {
    | Remedy::MoveReplayOutOfCrate => {
      "drive the subject from an external test crate through public API only, with no hidden or `test-support` \
       item; when the public API cannot drive a step of the model, follow docs/design/spec-kind.md section 3.3"
    },
    | Remedy::ReplayThroughLibraries => {
      "replay through library crates under crates/ only: a tool or the examples package is not public API"
    },
    | Remedy::DeclareKind => {
      "add `// spec-kind: interface`, `boundary` or `impl` before the first `module` of the file"
    },
  }
}

fn label(declared: Declared) -> &'static str {
  match declared {
    | Declared::Kind(Kind::Interface) => "interface",
    | Declared::Kind(Kind::Boundary) => "boundary",
    | Declared::Kind(Kind::Impl) => "impl",
    | Declared::Undeclared => "undeclared",
  }
}

/// The `// spec-kind:` line before the first `module`, if any.
fn header(path: &str, text: &str) -> Result<Declared, String> {
  let values: Vec<&str> = text
    .lines()
    .take_while(|line| !line.trim_start().starts_with("module "))
    .filter_map(|line| line.trim().strip_prefix("// spec-kind:"))
    .map(str::trim)
    .collect();
  match values.as_slice() {
    | [] => Ok(Declared::Undeclared),
    | ["interface"] => Ok(Declared::Kind(Kind::Interface)),
    | ["boundary"] => Ok(Declared::Kind(Kind::Boundary)),
    | ["impl"] => Ok(Declared::Kind(Kind::Impl)),
    | [other] => Err(input(path, format!("unknown kind `{other}`"))),
    | _ => Err(input(path, "more than one `// spec-kind:` line")),
  }
}

/// The entries of `directory`: none when it does not exist, an input error when it cannot be read.
fn entries(directory: &Path) -> Result<Vec<fs::DirEntry>, String> {
  match fs::read_dir(directory) {
    | Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(vec![]),
    | listing => listing.and_then(Iterator::collect).map_err(|err| input(directory.display(), err)),
  }
}

/// Every workspace crate `specs/*.qnt` under `crates/` and every `tools/*/specs/*.qnt` with its header.
fn specs(root: &Path, product_crates: &[WorkspaceCrate]) -> Result<BTreeMap<String, Declared>, String> {
  let mut found = BTreeMap::new();
  let mut visited = BTreeSet::new();
  for krate in product_crates {
    visited.insert(krate.name.clone());
    for file in entries(&root.join(&krate.rel_dir).join("specs"))? {
      let name = file.file_name().to_string_lossy().into_owned();
      if !name.ends_with(".qnt") {
        continue;
      }
      let path = format!("{}/specs/{name}", krate.rel_dir);
      let text = fs::read_to_string(file.path()).map_err(|err| input(&path, err))?;
      found.insert(path.clone(), header(&path, &text)?);
    }
  }
  let missed = missing_crates(product_crates, &visited);
  if !missed.is_empty() {
    return Err(input("workspace-crates", format!("missed workspace crate(s): {}", missed.join(", "))));
  }
  for package in entries(&root.join("tools"))?.into_iter().filter(|entry| entry.path().is_dir()) {
    for file in entries(&package.path().join("specs"))? {
      let name = file.file_name().to_string_lossy().into_owned();
      if !name.ends_with(".qnt") {
        continue;
      }
      let path = format!("tools/{}/specs/{name}", package.file_name().to_string_lossy());
      let text = fs::read_to_string(file.path()).map_err(|err| input(&path, err))?;
      found.insert(path.clone(), header(&path, &text)?);
    }
  }
  Ok(found)
}

/// The root workspace from `cargo metadata`, and every other manifest with a library.
fn workspace(root: &Path, product_crates: &[WorkspaceCrate]) -> Result<Workspace, String> {
  let output = Command::new("cargo")
    .args(["metadata", "--format-version", "1", "--no-deps", "--offline", "--manifest-path"])
    .arg(root.join("Cargo.toml"))
    .output()
    .map_err(|err| input("cargo metadata", err))?;
  if !output.status.success() {
    return Err(input("cargo metadata", String::from_utf8_lossy(&output.stderr).trim()));
  }
  let metadata: Metadata = serde_json::from_slice(&output.stdout).map_err(|err| input("cargo metadata", err))?;
  let product_by_name: BTreeMap<&str, &str> =
    product_crates.iter().map(|c| (c.name.as_str(), c.rel_dir.as_str())).collect();
  let mut found = Workspace { libraries: BTreeMap::new(), imported: BTreeMap::new() };
  let mut members = BTreeSet::new();
  for package in metadata.packages {
    let directory = package.manifest_path.parent().map(Path::to_path_buf).unwrap_or_default();
    members.insert(directory.strip_prefix(&metadata.workspace_root).map(Path::to_path_buf).unwrap_or_default());
    let lib = package.targets.iter().find(|target| target.kind.iter().any(|kind| kind == "lib" || kind == "rlib"));
    let Some(lib) = lib else { continue };
    found.imported.insert(lib.name.clone(), package.name.clone());
    if let Some(rel_dir) = product_by_name.get(package.name.as_str()) {
      found.libraries.insert(package.name, PathBuf::from(rel_dir));
    }
  }
  let mut manifests = vec![];
  every_manifest(root, &mut manifests);
  for manifest in manifests {
    let directory = manifest.parent().and_then(|dir| dir.strip_prefix(root).ok()).unwrap_or(Path::new(""));
    if members.contains(directory) {
      continue;
    }
    if let Some((lib, package)) = library_of(&manifest)? {
      found.imported.entry(lib).or_insert(package);
    }
  }
  Ok(found)
}

/// Every `Cargo.toml` outside build output, hidden directories and `node_modules`.
fn every_manifest(directory: &Path, out: &mut Vec<PathBuf>) {
  let Ok(entries) = fs::read_dir(directory) else { return };
  for entry in entries.flatten() {
    let path = entry.path();
    let name = entry.file_name().to_string_lossy().into_owned();
    if path.is_dir() {
      if !name.starts_with('.') && name != "target" && name != "node_modules" {
        every_manifest(&path, out);
      }
    } else if name == "Cargo.toml" {
      out.push(path);
    }
  }
}

/// The crate name and package name of a manifest with a library target.
fn library_of(manifest: &Path) -> Result<Option<(String, String)>, String> {
  let shown = manifest.display();
  let text = fs::read_to_string(manifest).map_err(|err| input(&shown, err))?;
  let parsed: toml::Table = toml::from_str(&text).map_err(|err| input(&shown, err))?;
  let Some(package) = parsed.get("package").and_then(|package| package.get("name")).and_then(|name| name.as_str())
  else {
    return Ok(None);
  };
  let lib = parsed.get("lib");
  let has_lib = lib.is_some() || manifest.with_file_name("src").join("lib.rs").is_file();
  let name = lib.and_then(|lib| lib.get("name")).and_then(|name| name.as_str()).map(str::to_owned);
  Ok(has_lib.then(|| (name.unwrap_or_else(|| package.replace('-', "_")), package.to_owned())))
}

/// A directory on the repository-relative path is `src`, `tests` below it included.
fn under_src(path: &str) -> bool {
  path.split('/').rev().skip(1).any(|part| part == "src")
}

/// Whether `text` uses `name::` as a path root.
fn mentions(text: &str, name: &str) -> bool {
  let pattern = format!("{name}::");
  text.match_indices(&pattern).any(|(at, _)| {
    !text[..at].chars().next_back().is_some_and(|before| before.is_alphanumeric() || before == '_' || before == ':')
  })
}

fn field<'a>(entry: &'a Value, name: &str, file: &str) -> Result<&'a str, String> {
  entry[name].as_str().ok_or_else(|| input(file, format!("no string `{name}`")))
}

/// The positive replays of `mbt-replays/*.json`, by spec.
fn replays(root: &Path, workspace: &Workspace) -> Result<BTreeMap<String, Vec<Replay>>, String> {
  let directory = fs::read_dir(root.join("mbt-replays")).map_err(|err| input("mbt-replays", err))?;
  let mut by_spec: BTreeMap<String, Vec<Replay>> = BTreeMap::new();
  for file in directory.flatten() {
    let name = file.file_name().to_string_lossy().into_owned();
    let Some(id) = name.strip_suffix(".json") else { continue };
    let file = format!("mbt-replays/{name}");
    let text = fs::read_to_string(root.join(&file)).map_err(|err| input(&file, err))?;
    let entry: Value = serde_json::from_str(&text).map_err(|err| input(&file, err))?;
    if entry["role"] != "positive" {
      continue;
    }
    let source = field(&entry, "source", &file)?;
    let code = fs::read_to_string(root.join(source)).map_err(|err| input(source, err))?;
    let mut named: BTreeSet<&str> = BTreeSet::from([field(&entry, "target_crate", &file)?]);
    named
      .extend(workspace.imported.iter().filter(|(lib, _)| mentions(&code, lib)).map(|(_, package)| package.as_str()));
    let named: BTreeMap<String, Package> = named
      .into_iter()
      .map(|package| {
        let class = if workspace.libraries.contains_key(package) { Package::Library } else { Package::Other };
        (package.to_owned(), class)
      })
      .collect();
    let host = if under_src(source) { Host::InCrate } else { Host::External };
    let replay = Replay { id: id.to_owned(), host, inside: format!("runs from {source}"), named };
    by_spec.entry(field(&entry, "spec", &file)?.to_owned()).or_default().push(replay);
  }
  Ok(by_spec)
}

fn off_surface(replay: &Replay) -> Vec<&str> {
  replay.named.iter().filter(|(_, class)| **class == Package::Other).map(|(name, _)| name.as_str()).collect()
}

fn replay_findings(declared: Declared, replays: &[Replay]) -> Vec<(Verdict, String)> {
  let Declared::Kind(claim) = declared else { return vec![] };
  replays
    .iter()
    .filter_map(|replay| {
      let exposure = replay_surface(&replay.named.values().map(|class| package_surface(*class)).collect::<Vec<_>>());
      let verdict = replay_verdict(claim, replay.host, exposure);
      let detail = match verdict {
        | Verdict::Allowed => return None,
        | Verdict::InterfaceReplayInCrate => replay.inside.clone(),
        | Verdict::InterfaceReplayOffSurface | Verdict::KindUndeclared => {
          format!("names {}", off_surface(replay).join(", "))
        },
      };
      Some((verdict, format!("replay {} {detail}", replay.id)))
    })
    .collect()
}

fn listing(specs: &BTreeMap<String, Declared>, replays: &BTreeMap<String, Vec<Replay>>) -> String {
  let mut out = String::new();
  for (path, declared) in specs {
    out.push_str(&format!("{path} {}\n", label(*declared)));
    for replay in replays.get(path).into_iter().flatten() {
      let host = if replay.host == Host::External { "external" } else { "in-crate" };
      let off = off_surface(replay);
      let off = if off.is_empty() { "-".to_owned() } else { off.join(",") };
      out.push_str(&format!("  {} {host} non-library:{off}\n", replay.id));
    }
  }
  out
}

/// The report: `[CODE] <path>: <detail>` and its `fix:` line, one pair per finding.
fn findings(specs: &BTreeMap<String, Declared>, replays: &BTreeMap<String, Vec<Replay>>) -> Vec<String> {
  let mut found: Vec<(String, Verdict, String)> = vec![];
  for (path, declared) in specs {
    let mine = replays.get(path).map(Vec::as_slice).unwrap_or_default();
    found.extend(replay_findings(*declared, mine).into_iter().map(|(verdict, detail)| (path.clone(), verdict, detail)));
    found.push((
      path.clone(),
      header_verdict(*declared),
      "has no `// spec-kind:` line before its first `module`".to_owned(),
    ));
  }
  found
    .into_iter()
    .filter_map(|(path, verdict, detail)| {
      hint(verdict).map(|remedy| format!("[{}] {path}: {detail}\n  fix: {}", code(verdict), advice(remedy)))
    })
    .collect()
}

pub fn execute(args: &[String]) -> Result<(), String> {
  let (root, list) = match args {
    | [root] => (root, false),
    | [root, flag] if flag == "--list" => (root, true),
    | _ => return Err("usage: xtask spec-kind <repository root> [--list]".into()),
  };
  let root = Path::new(root);
  let product_crates = load_product_crates(root).map_err(|err| input("workspace-crates", err))?;
  let specs = specs(root, &product_crates)?;
  let replays = replays(root, &workspace(root, &product_crates)?)?;
  if list {
    print!("{}", listing(&specs, &replays));
  }
  let found = findings(&specs, &replays);
  if found.is_empty() {
    println!("spec-kind: ok ({} specs)", specs.len());
    Ok(())
  } else {
    Err(found.join("\n"))
  }
}
