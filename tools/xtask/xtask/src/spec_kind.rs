// SPDX-License-Identifier: Apache-2.0
//! `spec-kind <root> [--list]` (#1191): every Quint spec declares the kind its replays prove. An
//! `interface` spec is replayed only from an external test crate that names library crates under
//! `crates/` and none of their hidden items, and a `boundary` or `impl` spec has no such replay.
//! The `impl` spec `<stem>.qnt` of a contract `<stem>_contract.qnt` observes state of its own.
//! Reading the files is tested; every decision on what they yield is in `spec-kind-domain`
//! (docs/design/spec-kind.md).
mod pair;
mod pairing;
mod paths;
mod source;
mod support;

use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::{Path, PathBuf},
  process::Command,
};

use serde::Deserialize;
use serde_json::Value;
use source::Reach;
use spec_kind_domain::{
  contract_invariant_scope, contract_invariant_verdict, driven_surface, header_verdict, hint, package_surface,
  pair_verdict, replay_surface, replay_verdict, run_passes, support_class, support_verdict, Declared, Host, Kind, Mode,
  Package, Remedy, Seen, Surface, Verdict,
};

#[derive(Deserialize)]
struct Metadata {
  packages:       Vec<MetadataPackage>,
  workspace_root: PathBuf,
}

#[derive(Deserialize)]
struct MetadataPackage {
  name:          String,
  manifest_path: PathBuf,
  targets:       Vec<Target>,
}

#[derive(Deserialize)]
struct Target {
  name: String,
  kind: Vec<String>,
}

/// What a positive replay compares, by its `mode`.
enum Compared {
  /// `quint-connect`: the fields of its `type State`.
  State,
  /// `fixture`: the keys of the trace states in this file, if it names one.
  Fixture(Option<String>),
  /// Any other mode, which the pair reader does not read.
  Unknown(String),
}

struct Replay {
  id:       String,
  source:   String,
  compared: Compared,
  host:     Host,
  /// Why the replay is in-crate, the rest of `replay <id> ...`; empty when it is external.
  inside:   String,
  /// Every package the replay names, with its class.
  named:    BTreeMap<String, Package>,
}

/// The library crates under `crates/` with their repository-relative directories, and the
/// package each crate name of the repository (root workspace and `tools/` workspaces) belongs to.
struct Workspace {
  libraries: BTreeMap<String, PathBuf>,
  imported:  BTreeMap<String, String>,
  /// The packages that declare the test-support role, by package name.
  support:   BTreeMap<String, support::Declaration>,
}

/// What the replays are judged against: the workspace, the hidden names of each library crate,
/// and the files each package's `src/` pulls in by `#[path]`, read once per package.
struct Reader<'a> {
  root:      &'a Path,
  workspace: &'a Workspace,
  hidden:    BTreeMap<String, BTreeSet<String>>,
  included:  BTreeMap<PathBuf, BTreeMap<String, String>>,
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
    | Verdict::KindUnderstated => "KIND_UNDERSTATED",
    | Verdict::TestSupportMisdeclared => "TEST_SUPPORT_MISDECLARED",
    | Verdict::PairUndistinguished => "PAIR_UNDISTINGUISHED",
    | Verdict::ContractInvariantReadsImpl => "CONTRACT_INVARIANT_READS_IMPL",
    | Verdict::ContractInvariantEmpty => "CONTRACT_INVARIANT_EMPTY",
    | Verdict::PairOneSided => "PAIR_ONE_SIDED",
    | Verdict::PairDangling => "PAIR_DANGLING",
    | Verdict::PairKinds => "PAIR_KINDS",
    | Verdict::PairUndeclared => "PAIR_UNDECLARED",
    | Verdict::PairUnmatched => "PAIR_UNMATCHED",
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
    | Remedy::KeepTestSupportApart => {
      "keep a test-support crate `publish = false`, a dev-dependency of every package that uses it, and free of \
       library crates under crates/; otherwise drop the role, and the crate counts as a tool"
    },
    | Remedy::DeclareInterface => {
      "set the header to `// spec-kind: interface`: the replay drives the spec through public API only"
    },
    | Remedy::DeclarePairBothWays => {
      "declare the pair in both headers: `// spec-pair: <counterpart>.qnt` on the line right after `// spec-kind:` in \
       each file"
    },
    | Remedy::NameAnExistingCounterpart => {
      "name the counterpart that exists in the same specs/ directory, or remove the `// spec-pair:` line and the \
       `_contract` name when the spec has no counterpart"
    },
    | Remedy::PairInterfaceWithImpl => {
      "a pair is the `interface` contract and the `impl` mechanism of one split (section 3.3); fix the kinds or the \
       counterpart"
    },
    | Remedy::ConstrainContractState => {
      "state the contract's invariant over its own state variables, what a user observes; an invariant that reads none \
       of them, such as `true`, checks nothing"
    },
    | Remedy::InvariantOverContractState => {
      "state the contract's invariant over what a user observes, with none of the impl spec's state variables; the \
       mechanism's invariant belongs in the impl spec"
    },
    | Remedy::SeparateObservations => {
      "keep the mechanism's own state in the impl spec, its invariant and its replay, and out of the contract; only \
       the driving actions and the state a rollback restores, such as `on`, may be shared"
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

/// An input the command cannot read, from `paths`.
fn unreadable(reason: String) -> String {
  format!("[SPEC_KIND_INPUT] {reason}")
}

/// The file name of a listed path.
fn name_of(path: &Path) -> String {
  path.file_name().map(|name| name.to_string_lossy().into_owned()).unwrap_or_default()
}

/// The headers of every spec: its kind, and its `// spec-pair:` value where it has one.
struct Headers {
  kinds: BTreeMap<String, Declared>,
  pairs: BTreeMap<String, String>,
}

/// Every `crates/*/specs/*.qnt` and `tools/*/specs/*.qnt` with its header.
fn specs(root: &Path) -> Result<Headers, String> {
  let mut found = Headers { kinds: BTreeMap::new(), pairs: BTreeMap::new() };
  for family in ["crates", "tools"] {
    for package in paths::listing(&root.join(family)).map_err(unreadable)? {
      if paths::entry(&package).map_err(unreadable)? != paths::Entry::Directory {
        continue;
      }
      for file in paths::listing(&package.join("specs")).map_err(unreadable)? {
        let name = name_of(&file);
        if !name.ends_with(".qnt") {
          continue;
        }
        let path = format!("{family}/{}/specs/{name}", name_of(&package));
        let text = fs::read_to_string(&file).map_err(|err| input(&path, err))?;
        found.kinds.insert(path.clone(), header(&path, &text)?);
        if let Some(pair) = pairing::pair_line(&text).map_err(|err| input(&path, err))? {
          found.pairs.insert(path, pair);
        }
      }
    }
  }
  Ok(found)
}

/// The root workspace from `cargo metadata`, and every other manifest with a library.
fn workspace(root: &Path) -> Result<Workspace, String> {
  let output = Command::new("cargo")
    .args(["metadata", "--format-version", "1", "--no-deps", "--offline", "--manifest-path"])
    .arg(root.join("Cargo.toml"))
    .output()
    .map_err(|err| input("cargo metadata", err))?;
  if !output.status.success() {
    return Err(input("cargo metadata", String::from_utf8_lossy(&output.stderr).trim()));
  }
  let metadata: Metadata = serde_json::from_slice(&output.stdout).map_err(|err| input("cargo metadata", err))?;
  let crates = metadata.workspace_root.join("crates");
  let mut found = Workspace { libraries: BTreeMap::new(), imported: BTreeMap::new(), support: BTreeMap::new() };
  let mut members = BTreeSet::new();
  for package in metadata.packages {
    let directory = package.manifest_path.parent().map(Path::to_path_buf).unwrap_or_default();
    members.insert(directory.strip_prefix(&metadata.workspace_root).map(Path::to_path_buf).unwrap_or_default());
    let lib = package.targets.iter().find(|target| target.kind.iter().any(|kind| kind == "lib" || kind == "rlib"));
    let Some(lib) = lib else { continue };
    found.imported.insert(lib.name.clone(), package.name.clone());
    if directory.parent() == Some(crates.as_path()) {
      let local = directory.strip_prefix(&metadata.workspace_root).map(Path::to_path_buf).unwrap_or(directory);
      found.libraries.insert(package.name, local);
    }
  }
  let mut found_manifests = vec![];
  every_manifest(root, &mut found_manifests).map_err(unreadable)?;
  let mut manifests = vec![];
  for path in found_manifests {
    let shown = path.display().to_string();
    let text = fs::read_to_string(&path).map_err(|err| input(&shown, err))?;
    let parsed: toml::Table = toml::from_str(&text).map_err(|err| input(&shown, err))?;
    manifests.push((path, parsed));
  }
  for (manifest, parsed) in &manifests {
    let directory = manifest.parent().and_then(|dir| dir.strip_prefix(root).ok()).unwrap_or(Path::new(""));
    if members.contains(directory) {
      continue;
    }
    if let Some((lib, package)) = library_of(manifest, parsed).map_err(unreadable)? {
      found.imported.entry(lib).or_insert(package);
    }
  }
  found.support =
    support::declarations(root, &manifests, &found.libraries).map_err(|err| input("test-support declaration", err))?;
  Ok(found)
}

/// Every `Cargo.toml` outside build output, hidden directories and `node_modules`.
fn every_manifest(directory: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
  for path in paths::listing(directory)? {
    let name = name_of(&path);
    if name.starts_with('.') || name == "target" || name == "node_modules" {
      continue;
    }
    match paths::entry(&path)? {
      | paths::Entry::Directory => every_manifest(&path, out)?,
      | paths::Entry::File if name == "Cargo.toml" => out.push(path),
      | paths::Entry::File | paths::Entry::Missing => {},
    }
  }
  Ok(())
}

/// The crate name and package name of a manifest with a library target.
fn library_of(manifest: &Path, parsed: &toml::Table) -> Result<Option<(String, String)>, String> {
  let Some(package) = parsed.get("package").and_then(|package| package.get("name")).and_then(|name| name.as_str())
  else {
    return Ok(None);
  };
  let lib = parsed.get("lib");
  let has_lib = lib.is_some() || paths::is_file(&manifest.with_file_name("src").join("lib.rs"))?;
  let name = lib.and_then(|lib| lib.get("name")).and_then(|name| name.as_str()).map(str::to_owned);
  Ok(has_lib.then(|| (name.unwrap_or_else(|| package.replace('-', "_")), package.to_owned())))
}

/// A directory on the repository-relative path is `src`, `tests` below it included.
fn under_src(path: &str) -> bool {
  path.split('/').rev().skip(1).any(|part| part == "src")
}

/// The nearest directory above `source` with a `Cargo.toml`, repository-relative.
fn package_of(root: &Path, source: &str) -> Result<Option<PathBuf>, String> {
  for dir in Path::new(source).ancestors().skip(1) {
    if paths::is_file(&root.join(dir).join("Cargo.toml"))? {
      return Ok(Some(dir.to_path_buf()));
    }
  }
  Ok(None)
}

impl Reader<'_> {
  /// Why a replay is white-box: it runs from `src/`, compiles a file there, is pulled into the
  /// library by `#[path]`, or names an item hidden from the public API. `None` when it is external.
  fn inside(
    &mut self,
    source: &str,
    reach: &Reach,
    named: &BTreeMap<String, Package>,
  ) -> Result<Option<String>, String> {
    if let Some(file) = reach.files.iter().find(|file| under_src(file)) {
      return Ok(Some(if file == source { format!("runs from {source}") } else { format!("compiles {file}") }));
    }
    if let Some(package) = package_of(self.root, source).map_err(unreadable)? {
      if !self.included.contains_key(&package) {
        let included = source::included_by_src(self.root, &package).map_err(|err| input("replay source", err))?;
        self.included.insert(package.clone(), included);
      }
      if let Some(by) = self.included[&package].get(source) {
        return Ok(Some(format!("runs from {source}, which {by} includes by `#[path]`")));
      }
    }
    for package in named.keys().filter(|package| self.workspace.libraries.contains_key(*package)) {
      if let Some(name) = self.hidden.get(package).and_then(|names| names.intersection(&reach.segments).next()) {
        return Ok(Some(format!("uses `{name}` of {package}, hidden from rustdoc or gated by `test-support`")));
      }
    }
    Ok(None)
  }
}

fn field<'a>(entry: &'a Value, name: &str, file: &str) -> Result<&'a str, String> {
  entry[name].as_str().ok_or_else(|| input(file, format!("no string `{name}`")))
}

/// The positive replays of `mbt-replays/*.json`, by spec.
fn replays(root: &Path, workspace: &Workspace) -> Result<BTreeMap<String, Vec<Replay>>, String> {
  if paths::entry(&root.join("mbt-replays")).map_err(unreadable)? == paths::Entry::Missing {
    return Err(input("mbt-replays", "no such directory"));
  }
  let directory = paths::listing(&root.join("mbt-replays")).map_err(unreadable)?;
  let mut by_spec: BTreeMap<String, Vec<Replay>> = BTreeMap::new();
  let hidden = source::hidden_names(root, &workspace.libraries).map_err(|err| input("library source", err))?;
  let mut reader = Reader { root, workspace, hidden, included: BTreeMap::new() };
  for file in directory {
    let name = name_of(&file);
    let Some(id) = name.strip_suffix(".json") else { continue };
    let file = format!("mbt-replays/{name}");
    let text = fs::read_to_string(root.join(&file)).map_err(|err| input(&file, err))?;
    let entry: Value = serde_json::from_str(&text).map_err(|err| input(&file, err))?;
    if entry["role"] != "positive" {
      continue;
    }
    let source = field(&entry, "source", &file)?;
    let reach = source::reach(root, source).map_err(|err| input("replay source", err))?;
    let mut named: BTreeSet<&str> = BTreeSet::from([field(&entry, "target_crate", &file)?]);
    named.extend(
      workspace.imported.iter().filter(|(lib, _)| reach.roots.contains(*lib)).map(|(_, package)| package.as_str()),
    );
    let named: BTreeMap<String, Package> = named
      .into_iter()
      .map(|package| {
        let class = if workspace.libraries.contains_key(package) {
          Package::Library
        } else {
          support_class(workspace.support.get(package).map(|declaration| declaration.facts))
        };
        (package.to_owned(), class)
      })
      .collect();
    let why = reader.inside(source, &reach, &named)?;
    let host = if why.is_some() { Host::InCrate } else { Host::External };
    let compared = match entry["mode"].as_str() {
      | Some("quint-connect") => Compared::State,
      | Some("fixture") => Compared::Fixture(entry["fixture"].as_str().map(str::to_owned)),
      | other => Compared::Unknown(other.unwrap_or("none").to_owned()),
    };
    let replay =
      Replay { id: id.to_owned(), source: source.to_owned(), compared, host, inside: why.unwrap_or_default(), named };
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
      let named: Vec<Surface> = replay.named.values().map(|class| package_surface(*class)).collect();
      let library = replay.named.values().any(|class| *class == Package::Library);
      let exposure = driven_surface(replay_surface(&named), library);
      let verdict = replay_verdict(claim, replay.host, exposure);
      let detail = match verdict {
        | Verdict::Allowed => return None,
        | Verdict::InterfaceReplayInCrate => replay.inside.clone(),
        | Verdict::KindUnderstated => {
          "runs from an external test crate and names library crates only, with no hidden item".to_owned()
        },
        | Verdict::InterfaceReplayOffSurface
        | Verdict::KindUndeclared
        | Verdict::TestSupportMisdeclared
        | Verdict::PairUndistinguished
        | Verdict::ContractInvariantReadsImpl
        | Verdict::ContractInvariantEmpty
        | Verdict::PairOneSided
        | Verdict::PairDangling
        | Verdict::PairKinds
        | Verdict::PairUndeclared
        | Verdict::PairUnmatched => match off_surface(replay).as_slice() {
          | [] => "names no library crate, only test-support crates".to_owned(),
          | names => format!("names {}", names.join(", ")),
        },
      };
      Some((verdict, format!("replay {} {detail}", replay.id)))
    })
    .collect()
}

/// The invariant each `quint-verify/*.json` registers, by spec.
fn invariants(root: &Path) -> Result<BTreeMap<String, Vec<(String, String)>>, String> {
  let mut found = BTreeMap::new();
  for file in paths::listing(&root.join("quint-verify")).map_err(unreadable)? {
    let name = name_of(&file);
    if !name.ends_with(".json") {
      continue;
    }
    let file = format!("quint-verify/{name}");
    let text = fs::read_to_string(root.join(&file)).map_err(|err| input(&file, err))?;
    let entry: Value = serde_json::from_str(&text).map_err(|err| input(&file, err))?;
    if let (Some(spec), Some(main), Some(invariant)) =
      (entry["spec"].as_str(), entry["main"].as_str(), entry["invariant"].as_str())
    {
      found.entry(spec.to_owned()).or_insert_with(Vec::new).push((main.to_owned(), invariant.to_owned()));
    }
  }
  Ok(found)
}

/// What one side of a pair observes, by dimension.
struct Observed {
  state:     BTreeSet<String>,
  invariant: BTreeSet<String>,
  /// Every name the invariant uses, declared in the module or not.
  named:     BTreeSet<String>,
  /// `None` when the spec has no positive replay.
  compared:  Option<BTreeSet<String>>,
}

fn observed(
  root: &Path,
  path: &str,
  invariants: &BTreeMap<String, Vec<(String, String)>>,
  replays: &[Replay],
) -> Result<Observed, String> {
  let text = fs::read_to_string(root.join(path)).map_err(|err| input(path, err))?;
  let (main, name) = match invariants.get(path).map(Vec::as_slice) {
    | Some([registration]) => registration,
    | Some([]) | None => return Err(input(path, "no `quint-verify/*.json` registers its main and invariant")),
    | Some(_) => return Err(input(path, "more than one `quint-verify/*.json` registers it")),
  };
  let module = pair::module(path, &text, main).map_err(|err| input("pair spec", err))?;
  let named = module.uses(path, name).map_err(|err| input("pair spec", err))?;
  let invariant = named.iter().filter(|word| module.vars.contains(*word)).cloned().collect();
  let mut compared: Option<BTreeSet<String>> = None;
  for replay in replays {
    let fields = match &replay.compared {
      | Compared::State => {
        let text = fs::read_to_string(root.join(&replay.source)).map_err(|err| input(&replay.source, err))?;
        pair::compared(&replay.source, &text).map_err(|err| input("pair replay", err))?
      },
      | Compared::Fixture(Some(fixture)) => {
        let text = fs::read_to_string(root.join(fixture)).map_err(|err| input(fixture, err))?;
        pair::fixture_fields(fixture, &text, &module.vars).map_err(|err| input("pair replay", err))?
      },
      | Compared::Fixture(None) => {
        return Err(input(
          format!("mbt-replays/{}.json", replay.id),
          "a fixture replay of a pair spec names no `fixture`",
        ))
      },
      | Compared::Unknown(mode) => {
        return Err(input(
          format!("mbt-replays/{}.json", replay.id),
          format!("mode `{mode}`, which the pair reader does not read"),
        ))
      },
    };
    compared.get_or_insert_with(BTreeSet::new).extend(fields);
  }
  Ok(Observed { state: module.vars, invariant, named, compared })
}

/// One dimension of a contract pair: the `impl` side's variables split by whether the contract
/// observes them too.
struct Dimension {
  contract:  String,
  mechanism: String,
  /// The dimension as `--list` names it, and as the report line describes it.
  what:      (&'static str, &'static str),
  own:       Vec<String>,
  shared:    Vec<String>,
  verdict:   Verdict,
}

impl Dimension {
  fn finding(&self) -> Option<(String, Verdict, String)> {
    let shared = self.shared.join(", ");
    let detail = match self.verdict {
      | Verdict::ContractInvariantReadsImpl => {
        format!("its invariant reads state variables of {}: {shared}", self.mechanism)
      },
      | Verdict::ContractInvariantEmpty => {
        "its invariant reads none of its state variables, so it constrains nothing".to_owned()
      },
      | _ => format!("{} has no {} of its own; the contract observes every one: {shared}", self.mechanism, self.what.1),
    };
    (self.verdict != Verdict::Allowed).then(|| (self.contract.clone(), self.verdict, detail))
  }
}

/// Every `<stem>_contract.qnt` with an `<stem>.qnt` beside it: in each dimension the `impl` side
/// must observe a variable the contract does not. Without a positive replay of the `impl` spec
/// there is no compared field to judge.
fn pairs(
  root: &Path,
  judged: &[(String, String)],
  replays: &BTreeMap<String, Vec<Replay>>,
) -> Result<Vec<Dimension>, String> {
  let invariants = invariants(root)?;
  let mut found = vec![];
  for (contract, mechanism) in judged {
    let (contract, mechanism) = (contract.clone(), mechanism.clone());
    let side = |path: &str| observed(root, path, &invariants, replays.get(path).map(Vec::as_slice).unwrap_or_default());
    let (inner, outer) = (side(&mechanism)?, side(&contract)?);
    let empty = BTreeSet::new();
    let dimensions = [
      (("state", "state variable"), Some(&inner.state), &outer.state),
      (("invariant", "variable its invariant reads"), Some(&inner.invariant), &outer.invariant),
      (
        ("compared", "field its positive replays compare"),
        inner.compared.as_ref(),
        outer.compared.as_ref().unwrap_or(&empty),
      ),
    ];
    for (what, mine, theirs) in dimensions {
      let Some(mine) = mine else { continue };
      let seen: Vec<Seen> =
        mine.iter().map(|name| if theirs.contains(name) { Seen::Shared } else { Seen::Own }).collect();
      let (shared, own): (Vec<String>, Vec<String>) = mine.iter().cloned().partition(|name| theirs.contains(name));
      let (contract, mechanism) = (contract.clone(), mechanism.clone());
      found.push(Dimension { contract, mechanism, what, own, shared, verdict: pair_verdict(&seen) });
    }
    // The state variables of either spec that the contract's invariant names, declared by the
    // contract or not.
    let read: Vec<String> =
      outer.named.iter().filter(|name| inner.state.contains(*name) || outer.state.contains(*name)).cloned().collect();
    let (shared, own): (Vec<String>, Vec<String>) = read.iter().cloned().partition(|name| inner.state.contains(name));
    let seen: Vec<Seen> =
      read.iter().map(|name| if inner.state.contains(name) { Seen::Shared } else { Seen::Own }).collect();
    found.push(Dimension {
      contract: contract.clone(),
      mechanism: mechanism.clone(),
      what: ("contract-invariant", "variable the contract's invariant reads"),
      own,
      shared,
      verdict: contract_invariant_verdict(&seen),
    });
    // The contract's own state variables among them: an invariant with none constrains nothing.
    let (declared, undeclared): (Vec<String>, Vec<String>) =
      read.iter().cloned().partition(|name| outer.state.contains(name));
    let scope: Vec<Seen> =
      read.iter().map(|name| if outer.state.contains(name) { Seen::Own } else { Seen::Shared }).collect();
    found.push(Dimension {
      contract: contract.clone(),
      mechanism,
      what: ("contract-scope", "state variable of the contract its invariant reads"),
      own: declared,
      shared: undeclared,
      verdict: contract_invariant_scope(&scope),
    });
  }
  Ok(found)
}

fn names(list: &[String]) -> String {
  if list.is_empty() {
    "-".to_owned()
  } else {
    list.join(",")
  }
}

fn listing(specs: &BTreeMap<String, Declared>, replays: &BTreeMap<String, Vec<Replay>>, pairs: &[Dimension]) -> String {
  let mut out = String::new();
  for (path, declared) in specs {
    out.push_str(&format!("{path} {}\n", label(*declared)));
    for dimension in pairs.iter().filter(|dimension| &dimension.contract == path) {
      out.push_str(&format!(
        "  pair {} {} own:{} shared:{}\n",
        dimension.mechanism,
        dimension.what.0,
        names(&dimension.own),
        names(&dimension.shared)
      ));
    }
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
/// Each declared test-support crate whose declaration does not hold, with the facts that fail.
fn support_findings(workspace: &Workspace) -> Vec<(String, Verdict, String)> {
  workspace
    .support
    .iter()
    .map(|(name, declaration)| {
      let facts = declaration.facts;
      let failed: Vec<&str> = [
        (facts.unpublished, "is published"),
        (facts.dev_only, "is a normal or build dependency of a package"),
        (facts.no_product_dependency, "depends on a library crate under crates/"),
      ]
      .into_iter()
      .filter_map(|(holds, what)| (!holds).then_some(what))
      .collect();
      let detail = format!("{name} declares the test-support role but {}", failed.join(", and "));
      (declaration.manifest.clone(), support_verdict(facts), detail)
    })
    .collect()
}

fn findings(
  specs: &BTreeMap<String, Declared>,
  replays: &BTreeMap<String, Vec<Replay>>,
  workspace: &Workspace,
  pairs: &[Dimension],
) -> Vec<String> {
  let mut found: Vec<(String, Verdict, String)> = support_findings(workspace);
  found.extend(pairs.iter().filter_map(Dimension::finding));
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

/// A GitHub workflow command's message: `%`, `\r` and `\n` escaped.
fn annotation(text: &str) -> String {
  text.replace('%', "%25").replace('\r', "%0D").replace('\n', "%0A")
}

pub fn execute(args: &[String]) -> Result<(), String> {
  let (root, list, mode) = match args {
    | [root] => (root, false, Mode::Check),
    | [root, flag] if flag == "--list" => (root, true, Mode::Check),
    | [root, flag] if flag == "--warn" => (root, false, Mode::Warn),
    | _ => return Err("usage: xtask spec-kind <repository root> [--list | --warn]".into()),
  };
  let root = Path::new(root);
  let headers = specs(root)?;
  let specs = &headers.kinds;
  let pairing = pairing::pairing(specs, &headers.pairs);
  let workspace = workspace(root)?;
  let replays = replays(root, &workspace)?;
  let pairs = pairs(root, &pairing.judged, &replays)?;
  if list {
    print!("{}", listing(specs, &replays, &pairs));
  }
  let mut found = findings(specs, &replays, &workspace, &pairs);
  found.extend(pairing.findings.into_iter().filter_map(|(path, verdict, detail)| {
    hint(verdict).map(|remedy| format!("[{}] {path}: {detail}\n  fix: {}", code(verdict), advice(remedy)))
  }));
  let passes = run_passes(mode, found.is_empty());
  if found.is_empty() {
    println!("spec-kind: ok ({} specs)", specs.len());
  } else if passes {
    // GitHub shows ten warnings per step, so the count comes first.
    let count = format!(
      "{} findings across {} specs read; they stay warnings until they reach zero (#1893)",
      found.len(),
      specs.len()
    );
    println!("::warning title=spec-kind count::{}", annotation(&count));
    for finding in &found {
      println!("::warning title=spec-kind::{}", annotation(finding));
    }
    println!("spec-kind: {count}");
  }
  if passes {
    Ok(())
  } else {
    Err(found.join("\n"))
  }
}
