// SPDX-License-Identifier: Apache-2.0
//! `spec-kind <root> [--list]` (#1191, #2745): every Quint spec declares its kind, a spec of a
//! crate keeps API and internals apart, and the list `docs/verification/spec-separation.lock` names
//! the ones that do not yet. Reading the files is tested; every decision on what they yield is in
//! `spec-kind-domain` (docs/design/spec-kind.md).

pub(crate) mod layout;
mod layout_diff;
pub(crate) mod layout_io;
mod list;
pub(crate) mod proof_part;
pub(crate) mod text;

use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs,
  io::ErrorKind,
  path::{Path, PathBuf},
  process::Command,
};

use serde::Deserialize;
use serde_json::Value;
use spec_kind_domain::{
  finding_weight, header_verdict, hint, package_surface, replay_surface, replay_verdict, sign_verdict, spec_verdict,
  spec_weight, Base, Declared, Host, Kind, Package, Remedy, Row, RowVerdict, Sign, Verdict, Weight,
};

pub(crate) use self::list::git_paths;
use self::{
  list::{BaseTree, List, LIST},
  proof_part::Registry,
  text::{cites_pekko, has_unapproved_caution, names_state, without_comments, words, QuintText, Registered},
};
use crate::workspace_crates::{load_product_crates, WorkspaceCrate};

pub(crate) const DIFFERENCES: &str = "docs/pekko-differences";
/// Pekko has no edge module, so a spec there has no line to cite.
pub(crate) const WITHOUT_PEKKO: &str = "crates/edge/";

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
  target_crate: String,
  source: String,
  /// The text of `source` without its comments.
  code: String,
  /// Every package the replay names, with its class.
  named: BTreeMap<String, Package>,
}

impl Replay {
  fn host(&self) -> Host {
    if under_src(&self.source) {
      Host::InCrate
    } else {
      Host::External
    }
  }
}

struct Spec {
  declared: Declared,
  /// What is wrong with the header when it declares no kind.
  fault: String,
  text: String,
  quint: QuintText,
}

/// A finding on one spec and the rest of its line in the report.
type Finding = (Verdict, String);

/// The fields of an entry in `docs/pekko-differences/` that say whether a user can see it.
#[derive(Deserialize)]
struct Difference {
  status: String,
  api_visible: Option<bool>,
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
    | Verdict::HiddenItem => "HIDDEN_ITEM",
    | Verdict::NoContractForm => "NO_CONTRACT_FORM",
    | Verdict::NoContractAbove => "NO_CONTRACT_ABOVE",
    | Verdict::StateNotSeen => "STATE_NOT_SEEN",
    | Verdict::NoPekkoLines => "NO_PEKKO_LINES",
    | Verdict::CautionNotApproved => "CAUTION_NOT_APPROVED",
    | Verdict::KindUndeclared => "KIND_UNDECLARED",
    | Verdict::KindUnreadable => "SPEC_KIND_INPUT",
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
    | Remedy::ReplayWithoutHiddenItems => {
      "drive the subject through public API only; when the public API cannot drive a step of the model, follow \
       docs/design/spec-kind.md section 3.3"
    },
    | Remedy::StateContract => "state the contract in the form of docs/design/spec-kind.md section 4.1",
    | Remedy::KeepContract => "tie the model to the contract it has to keep, docs/design/spec-kind.md section 4.2",
    | Remedy::SplitInternals => "leave what no user can see to an internal spec, docs/design/spec-kind.md section 3.3",
    | Remedy::CitePekko => "cite the Pekko v2.0.0 source as `<file>:<line>`, docs/design/spec-kind.md section 1.1",
    | Remedy::AskOwner => {
      "state Pekko's behaviour, and take the difference to the owner; when the owner has approved it, cite the \
       approval behind `CAUTION` as `(YYYY-MM-DD, #<issue>)`, docs/design/spec-kind.md section 1.1"
    },
    | Remedy::DeclareKind => {
      "write one line `// spec-kind: interface`, `boundary` or `impl` before the first `module` of the file"
    },
  }
}

fn label(declared: Declared) -> &'static str {
  match declared {
    | Declared::Kind(Kind::Interface) => "interface",
    | Declared::Kind(Kind::Boundary) => "boundary",
    | Declared::Kind(Kind::Impl) => "impl",
    | Declared::Undeclared => "undeclared",
    | Declared::Unreadable => "unreadable",
  }
}

/// What the lines before the first `module` say after `prefix`.
fn header_values<'a>(text: &'a str, prefix: &'a str) -> impl Iterator<Item = &'a str> {
  text
    .lines()
    .take_while(|line| !line.trim_start().starts_with("module "))
    .filter_map(move |line| line.trim().strip_prefix(prefix))
    .map(str::trim)
}

/// The `// spec-kind:` line before the first `module`, and what is wrong with it.
pub(crate) fn header(text: &str) -> (Declared, String) {
  let values: Vec<&str> = header_values(text, "// spec-kind:").collect();
  match values.as_slice() {
    | [] => (Declared::Undeclared, "has no `// spec-kind:` line before its first `module`".into()),
    | ["interface"] => (Declared::Kind(Kind::Interface), String::new()),
    | ["boundary"] => (Declared::Kind(Kind::Boundary), String::new()),
    | ["impl"] => (Declared::Kind(Kind::Impl), String::new()),
    | [other] => (Declared::Unreadable, format!("unknown kind `{other}`")),
    | _ => (Declared::Unreadable, "more than one `// spec-kind:` line".into()),
  }
}

/// The files of `directory` with this extension, by repository-relative path.
pub(crate) fn files(root: &Path, directory: &str, extension: &str) -> Result<BTreeMap<String, String>, String> {
  let mut found = BTreeMap::new();
  for entry in fs::read_dir(root.join(directory)).map_err(|err| input(directory, err))? {
    let path = entry.map_err(|err| input(directory, err))?.path();
    if path.extension().is_some_and(|found| found == extension) {
      let shown = format!("{directory}/{}", path.file_name().unwrap_or_default().to_string_lossy());
      let text = fs::read_to_string(&path).map_err(|err| input(&shown, err))?;
      found.insert(shown, text);
    }
  }
  Ok(found)
}

/// Whether `parts` has a `specs` directory segment followed by one or more non-hidden segments.
fn is_in_specs_dir(parts: &[&str]) -> bool {
  let Some(pos) = parts.iter().position(|&part| part == "specs") else {
    return false;
  };
  let rest = &parts[pos + 1..];
  !rest.is_empty() && rest.iter().all(|seg| !seg.is_empty() && !seg.starts_with('.'))
}

/// Every `.qnt` under `crates/` and every `tools/*/specs/**/*.qnt` that git tracks or would add,
/// and one error for each file under `crates/` that lies in no `specs/` directory.
fn specs(root: &Path) -> Result<(BTreeMap<String, Spec>, Vec<String>), String> {
  let (mut found, mut errors) = (BTreeMap::new(), vec![]);
  for path in git_paths(root, &["ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "*.qnt"])? {
    let parts: Vec<&str> = path.split('/').collect();
    let in_specs = is_in_specs_dir(&parts);
    let is_tool_spec = parts[0] == "tools"
      && in_specs
      && ((parts.len() >= 4 && parts[2] == "specs")
        || (parts.len() >= 5 && parts[1] == "xtask" && parts[3] == "specs"));
    if parts[0] != "crates" && !is_tool_spec {
      continue;
    }
    let text = match fs::read_to_string(root.join(&path)) {
      | Err(err) if err.kind() == ErrorKind::NotFound => continue,
      | read => read.map_err(|err| input(&path, err))?,
    };
    if !in_specs {
      errors.push(input(&path, "lies in no `specs/` directory, so no check would find it"));
      continue;
    }
    let (declared, fault) = header(&text);
    found.insert(path, Spec { declared, fault, quint: QuintText::parse(&text), text });
  }
  Ok((found, errors))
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
    // `fraktor-testkit-itf` is the dual-mode ITF replay harness (like `quint-connect`), not a
    // subject crate.
    if package.name == "fraktor-testkit-itf" {
      continue;
    }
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
  let mut by_spec: BTreeMap<String, Vec<Replay>> = BTreeMap::new();
  for (file, text) in files(root, "mbt-replays", "json")? {
    let id = file.trim_start_matches("mbt-replays/").trim_end_matches(".json").to_owned();
    let entry: Value = serde_json::from_str(&text).map_err(|err| input(&file, err))?;
    if entry["role"] != "positive" {
      continue;
    }
    let source = field(&entry, "source", &file)?;
    let code = fs::read_to_string(root.join(source)).map_err(|err| input(source, err))?;
    let target_crate = field(&entry, "target_crate", &file)?;
    let mut named: BTreeSet<&str> = BTreeSet::from([target_crate]);
    named
      .extend(workspace.imported.iter().filter(|(lib, _)| mentions(&code, lib)).map(|(_, package)| package.as_str()));
    let named: BTreeMap<String, Package> = named
      .into_iter()
      .map(|package| {
        let class = if workspace.libraries.contains_key(package) { Package::Library } else { Package::Other };
        (package.to_owned(), class)
      })
      .collect();
    let replay = Replay {
      id,
      target_crate: target_crate.to_owned(),
      source: source.to_owned(),
      code: without_comments(&code),
      named,
    };
    by_spec.entry(field(&entry, "spec", &file)?.to_owned()).or_default().push(replay);
  }
  Ok(by_spec)
}

/// What `quint-verify/*.json` checks, by spec.
fn registrations(registry: &Registry) -> Result<BTreeMap<String, Registered>, String> {
  let mut by_spec = BTreeMap::new();
  for (file, entry) in registry.entries() {
    let registered =
      Registered { main: field(entry, "main", file)?.into(), invariant: field(entry, "invariant", file)?.into() };
    by_spec.insert(field(entry, "spec", file)?.to_owned(), registered);
  }
  Ok(by_spec)
}

/// The lasting differences from Pekko that a user can see.
fn visible_differences(root: &Path) -> Result<usize, String> {
  let mut visible = 0;
  for (file, text) in files(root, DIFFERENCES, "yaml")? {
    let entry: Difference = serde_saphyr::from_str(&text).map_err(|err| input(file, err))?;
    visible += usize::from(entry.status != "open" && entry.api_visible != Some(false));
  }
  Ok(visible)
}

fn off_surface(replay: &Replay) -> Vec<&str> {
  replay.named.iter().filter(|(_, class)| **class == Package::Other).map(|(name, _)| name.as_str()).collect()
}

fn replay_findings(claim: Kind, replays: &[Replay]) -> Vec<Finding> {
  let finding = |replay: &Replay| {
    let exposure = replay_surface(&replay.named.values().map(|class| package_surface(*class)).collect::<Vec<_>>());
    let verdict = replay_verdict(claim, replay.host(), exposure);
    let detail = match replay.host() {
      | Host::InCrate => format!("runs from {}", replay.source),
      | Host::External => format!("names {}", off_surface(replay).join(", ")),
    };
    (verdict, format!("replay {} {detail}", replay.id))
  };
  replays.iter().map(finding).collect()
}

/// Whether the spec follows the rules of `0.2.x`, which allow no second state variable.
fn has_one_state_record(text: &str) -> bool {
  header_values(text, "// spec-version:").any(|version| version.starts_with("0.2."))
}

/// How an `impl` spec keeps a contract.
#[derive(Clone)]
struct Tie {
  /// The file of the contract.
  above: String,
  /// Where the model holds the contract state: `seen`, or `state.seen` in a state record.
  seen: String,
}

/// The contract that each `impl` spec keeps, or why it keeps none.
fn ties<'a>(
  specs: &'a BTreeMap<String, Spec>,
  registered: &BTreeMap<String, Registered>,
  parents: &BTreeMap<&'a str, String>,
) -> BTreeMap<&'a str, Result<Tie, String>> {
  let tie = |path: &str, spec: &Spec| {
    let Some((rules, file)) = spec.quint.contract_import() else {
      return Err("has not one line `import <x>_rules as contract from \"<file>\"`".into());
    };
    let above = beside(path, &format!("{file}.qnt"));
    let stated = specs.get(&above).filter(|above| above.quint.has_rules(rules)).map(|above| above.declared);
    if !matches!(stated, Some(Declared::Kind(Kind::Interface | Kind::Boundary))) {
      return Err(format!(
        "imports `{rules}` from {above}, which is no `interface` or `boundary` spec with that contract"
      ));
    }
    let registered = registered.get(path);
    let kept = if has_one_state_record(&spec.text) {
      spec.quint.keeps_its_contract_in_the_state(registered)
    } else {
      spec.quint.keeps_its_contract(registered)
    };
    kept.map(|seen| Tie { above, seen })
  };
  let models = specs.iter().filter(|(_, spec)| spec.declared == Declared::Kind(Kind::Impl));
  let (parts, models): (Vec<_>, Vec<_>) = models.partition(|(path, _)| parents.contains_key(path.as_str()));
  let mut ties: BTreeMap<_, _> = models.into_iter().map(|(path, spec)| (path.as_str(), tie(path, spec))).collect();
  for (path, spec) in parts {
    let parent = parents[path.as_str()].as_str();
    let above = match ties.get(parent) {
      | Some(Ok(tie)) => proves_for(path, spec, parent, tie, specs, registered).map(|()| tie.clone()),
      | Some(Err(missing)) => Err(format!("its parent {parent} {missing}")),
      | None => Err(format!("its parent {parent} is no `impl` spec under `specs/`")),
    };
    ties.insert(path.as_str(), above);
  }
  ties
}

/// Whether a proof part checks the contract of its parent, on the state of its parent.
fn proves_for(
  path: &str,
  spec: &Spec,
  parent: &str,
  tie: &Tie,
  specs: &BTreeMap<String, Spec>,
  registered: &BTreeMap<String, Registered>,
) -> Result<(), String> {
  let contract = |path: &str, spec: &Spec| {
    spec.quint.contract_import().map(|(rules, file)| (rules.to_owned(), beside(path, &format!("{file}.qnt"))))
  };
  if contract(path, spec) != contract(parent, &specs[parent]) {
    return Err(format!("does not import the contract of its parent, {}, as `contract`", tie.above));
  }
  let model = registered.get(parent).map_or("", |registered| registered.main.as_str());
  let is_parent = |file: &str| beside(path, &format!("{file}.qnt")) == parent;
  spec.quint.keeps_the_contract_of(model, is_parent, &tie.seen, registered.get(path))
}

/// The repository-relative path of `file`, which the spec at `path` names from its own directory.
fn beside(path: &str, file: &str) -> String {
  let mut parts: Vec<&str> = path.split('/').collect();
  parts.pop();
  for part in file.split('/') {
    match part {
      | "." => {},
      | ".." => drop(parts.pop()),
      | _ => parts.push(part),
    }
  }
  parts.join("/")
}

fn signs(path: &str, spec: &Spec, replays: &[Replay], contract: Result<(), String>) -> Vec<(Sign, String)> {
  let mut seen = vec![];
  if let Some(replay) = replays.iter().find(|replay| words(&replay.code).any(|word| word == "test_support")) {
    seen.push((Sign::HiddenItem, format!("replay {} uses `test_support`", replay.id)));
  }
  let named: BTreeSet<&str> = replays.iter().flat_map(|replay| words(&replay.code)).collect();
  let unseen: Vec<&str> = spec.quint.state().into_iter().filter(|name| !names_state(&named, name)).collect();
  if !unseen.is_empty() {
    seen.push((Sign::StateNotSeen, format!("no replay names {}", unseen.join(", "))));
  }
  if !path.starts_with(WITHOUT_PEKKO) && !cites_pekko(&spec.text) {
    seen.push((Sign::NoPekkoLines, "cites no line of Pekko".into()));
  }
  if has_unapproved_caution(&spec.text) {
    seen.push((Sign::Caution, "says CAUTION and cites no `(YYYY-MM-DD, #<issue>)` behind it in that paragraph".into()));
  }
  seen.extend(contract.err().map(|missing| (Sign::NoContract, missing)));
  seen
}

/// The findings on every spec. A spec of a tool, or of the examples alone, only declares its kind.
fn findings<'a>(
  specs: &'a BTreeMap<String, Spec>,
  replays: &BTreeMap<String, Vec<Replay>>,
  registered: &BTreeMap<String, Registered>,
  parents: &BTreeMap<&'a str, String>,
) -> BTreeMap<&'a str, Vec<Finding>> {
  let ties = ties(specs, registered, parents);
  let is_kept = |path: &str| ties.values().flatten().any(|tie| tie.above == path);
  let contract = |path: &str, spec: &Spec| match ties.get(path) {
    | Some(tie) => tie.clone().map(drop),
    | None if spec.quint.is_library() && is_kept(path) => Ok(()),
    | None if spec.quint.is_library() => Err("no `impl` spec keeps the contract of this file of rules".into()),
    | None => spec.quint.checks_its_contract(registered.get(path)),
  };
  let judge = |path: &str, spec: &Spec| {
    let mut found = vec![(header_verdict(spec.declared), spec.fault.clone())];
    let Declared::Kind(claim) = spec.declared else { return found };
    let mine = replays.get(path).map(Vec::as_slice).unwrap_or_default();
    found.extend(replay_findings(claim, mine));
    let of_examples = !mine.is_empty() && mine.iter().all(|replay| replay.source.starts_with("examples/"));
    if path.starts_with("crates/") && !of_examples {
      let signs = signs(path, spec, mine, contract(path, spec));
      found.extend(signs.into_iter().map(|(sign, detail)| (sign_verdict(claim, sign), detail)));
    }
    found.retain(|(verdict, _)| *verdict != Verdict::Allowed);
    found
  };
  specs.iter().map(|(path, spec)| (path.as_str(), judge(path, spec))).collect()
}

fn codes(found: &[Finding]) -> String {
  let mut codes: Vec<&str> = found.iter().map(|(verdict, _)| code(*verdict)).collect();
  codes.dedup();
  codes.join(", ")
}

fn listing(
  specs: &BTreeMap<String, Spec>,
  replays: &BTreeMap<String, Vec<Replay>>,
  found: &BTreeMap<&str, Vec<Finding>>,
) -> String {
  let mut out = String::new();
  for (path, spec) in specs {
    let codes = codes(&found[path.as_str()]).replace(' ', "");
    let codes = if codes.is_empty() { "-" } else { &codes };
    out.push_str(&format!("{path} {} {codes}\n", label(spec.declared)));
    for replay in replays.get(path).into_iter().flatten() {
      let host = if replay.host() == Host::External { "external" } else { "in-crate" };
      let off = off_surface(replay);
      let off = if off.is_empty() { "-".to_owned() } else { off.join(",") };
      out.push_str(&format!("  {} {host} non-library:{off}\n", replay.id));
    }
  }
  out
}

/// What the list lets pass and what it does not.
#[derive(Default)]
struct Report {
  /// The specs behind an accepted row, each with its codes.
  listed: Vec<(String, String)>,
  errors: Vec<String>,
  certain: usize,
  reasoned: usize,
  /// The list is there and has no row left.
  is_empty: bool,
}

impl Report {
  fn judge(&mut self, path: &str, found: &[Finding], row: Row, base: Base) {
    let verdicts: Vec<Verdict> = found.iter().map(|(verdict, _)| *verdict).collect();
    let left = if found.is_empty() { "nothing".to_owned() } else { codes(found) };
    let (code, detail, fix) = match spec_verdict(&verdicts, row, base) {
      | RowVerdict::Clear | RowVerdict::RowBroken => return,
      | RowVerdict::Listed => {
        self.listed.push((path.to_owned(), left));
        self.certain += usize::from(spec_weight(&verdicts) == Weight::Certain);
        self.reasoned += usize::from(row == Row::Reasoned);
        return;
      },
      | RowVerdict::Stopped => {
        let stops = |weight| weight == Weight::Fatal || (weight == Weight::Certain && row == Row::Absent);
        for (verdict, detail) in found.iter().filter(|(verdict, _)| stops(finding_weight(*verdict))) {
          let fix = hint(*verdict).map_or("", advice);
          self.errors.push(format!("[{}] {path}: {detail}\n  fix: {fix}", code(*verdict)));
        }
        return;
      },
      | RowVerdict::RowUnused => {
        ("ROW_UNUSED", "has a row, and there is nothing left to separate".to_owned(), "delete the row")
      },
      | RowVerdict::RowAdded => (
        "ROW_ADDED",
        format!("has a new row for {left}, but the base has the spec without one"),
        "separate the spec; only a spec that the base does not have may get a row",
      ),
      | RowVerdict::RowRemoved => {
        ("ROW_REMOVED", format!("has lost its row and still shows {left}"), "separate the spec, or put the row back")
      },
      | RowVerdict::ReasonMissing => (
        "REASON_MISSING",
        format!("has a row without a reason for {left}"),
        "write `<path>  # <reason>`, and keep the reason as long as the row; docs/design/spec-kind.md section 5 names \
         the reasons that count",
      ),
    };
    self.errors.push(format!("[{code}] {path}: {detail}\n  fix: {fix}, in {LIST}"));
  }

  /// The rows, their number, the visible differences and what is new here. A line with nothing to
  /// say is left out. All but the rows are annotations in GitHub Actions as well.
  fn print(&self, visible_differences: usize, news: Vec<String>) {
    for (path, codes) in &self.listed {
      eprintln!("warning[unseparated-spec]: {path}: {codes}");
    }
    let in_ci = env::var("GITHUB_ACTIONS").as_deref() == Ok("true");
    let warn = |code: &str, line: &str| {
      eprintln!("warning[{code}]: {line}");
      if in_ci {
        println!("::warning title=spec-kind::{line}");
      }
    };
    let rows = self.listed.len();
    if rows > 0 {
      let (certain, hints, reasoned) = (self.certain, rows - self.certain, self.reasoned);
      let kinds = format!("{certain} by a certain finding, {hints} by hints only, {reasoned} with a reason");
      warn("spec-kind", &format!("specs not separated yet: {rows} ({kinds}), see {LIST}"));
    }
    if self.is_empty {
      let retire = format!("{LIST} has no row left; delete it and remove its rules from `xtask spec-kind`");
      warn("empty-spec-separation-lock", &retire);
    }
    if visible_differences > 0 {
      let seen = format!("lasting differences from Pekko that users can see: {visible_differences}");
      warn("spec-kind", &format!("{seen}, see {DIFFERENCES}/"));
    }
    for line in news {
      warn("spec-kind", &line);
    }
  }
}

/// What this tree adds to the list, changes behind a row, and adds of internal specs.
fn news(
  root: &Path,
  base: &BaseTree,
  here: &List,
  listed: &[(String, String)],
  specs: &BTreeMap<String, Spec>,
) -> Result<Vec<String>, String> {
  let rows = here.rows.iter().filter(|(path, _)| base.of(path) == Base::NewSpec);
  let added: Vec<String> = rows.map(|(path, entry)| format!("{path} ({})", entry.reason)).collect();
  let mut changed = vec![];
  for (path, _) in listed {
    if base.is_changed(root, path, &specs[path].text)? {
      changed.push(path.clone());
    }
  }
  let is_new_internal = |path: &str, spec: &Spec| {
    path.starts_with("crates/")
      && !base.has_spec(path)
      && matches!(spec.declared, Declared::Kind(Kind::Boundary | Kind::Impl))
  };
  let internal: Vec<String> = specs
    .iter()
    .filter(|(path, spec)| is_new_internal(path, spec))
    .map(|(path, spec)| format!("{path} ({} lines)", spec.text.lines().count()))
    .collect();
  let news = [("new rows", added), ("changed here and still not separated", changed), ("new internal specs", internal)];
  Ok(
    news
      .into_iter()
      .filter(|(_, names)| !names.is_empty())
      .map(|(what, names)| format!("{what}: {}", names.join(", ")))
      .collect(),
  )
}

const USAGE: &str = "usage: xtask spec-kind <repository root> [--list] [--check-layout] | --proof-part <spec>";

pub fn execute(args: &[String]) -> Result<(), String> {
  let Some((root, flags)) = args.split_first() else {
    return Err(USAGE.into());
  };
  if let [flag, spec] = flags {
    if flag == "--proof-part" {
      return proof_part::print_verdict(Path::new(root), spec);
    }
  }
  let mut list = false;
  let mut check_layout = false;
  for flag in flags {
    match flag.as_str() {
      | "--list" => list = true,
      | "--check-layout" => check_layout = true,
      | _ => return Err(USAGE.into()),
    }
  }
  let root = Path::new(root);
  let product_crates = load_product_crates(root).map_err(|err| input("workspace-crates", err))?;
  let (specs, mut errors) = specs(root)?;
  let replays = replays(root, &workspace(root, &product_crates)?)?;
  let registry = Registry::read(root)?;
  let mut parents = BTreeMap::new();
  for path in specs.keys() {
    match registry.parent_of(root, path) {
      | Some(Ok(parent)) => drop(parents.insert(path.as_str(), parent)),
      | Some(Err(broken)) => errors.push(proof_part::rejection(path, &broken)),
      | None => {},
    }
  }
  let found = findings(&specs, &replays, &registrations(&registry)?, &parents);
  if list {
    print!("{}", listing(&specs, &replays, &found));
  }
  let base = BaseTree::read(root)?;
  let here = List::read(root)?;
  let mut report = Report { errors, ..Report::default() };
  if base.as_ref().is_some_and(BaseTree::has_list) && here.is_none() {
    report.errors.push(format!(
      "[LIST_GONE] {LIST}: the base has the list and this tree has none\n  fix: put it back, empty when no row is \
       left; a change that retires the list removes its rules from `xtask spec-kind` as well"
    ));
  }
  report.is_empty = here.as_ref().is_some_and(|list| list.rows.is_empty() && list.errors.is_empty());
  let here = here.unwrap_or_default();
  report.errors.extend(here.errors.iter().cloned());
  let paths: BTreeSet<&str> = found.keys().copied().chain(here.rows.keys().map(String::as_str)).collect();
  for path in paths {
    let found = found.get(path).map(Vec::as_slice).unwrap_or_default();
    let row = here.rows.get(path).map_or(Row::Absent, |entry| entry.row);
    report.judge(path, found, row, base.as_ref().map_or(Base::NotCompared, |base| base.of(path)));
  }
  let declared_map: BTreeMap<String, Declared> =
    specs.iter().map(|(path, spec)| (path.clone(), spec.declared)).collect();
  let replay_targets: BTreeMap<String, BTreeSet<String>> =
    replays.iter().map(|(spec, list)| (spec.clone(), list.iter().map(|r| r.target_crate.clone()).collect())).collect();
  report.errors.extend(layout::evaluate_layout(root, check_layout, &declared_map, &replay_targets, &product_crates)?);
  let news = base.map_or(Ok(vec![]), |base| news(root, &base, &here, &report.listed, &specs))?;
  report.print(visible_differences(root)?, news);
  if report.errors.is_empty() {
    println!("spec-kind: ok ({} specs)", specs.len());
    Ok(())
  } else {
    Err(report.errors.join("\n"))
  }
}
