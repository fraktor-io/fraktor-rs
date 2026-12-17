// SPDX-License-Identifier: Apache-2.0
use super::{checked, log, Path, PathBuf, Result};
use coverage_domain::aligned;
use sha2::{Digest, Sha256};
use std::io;
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  process::Command,
};

type Groups = BTreeMap<String, (PathBuf, Vec<PathBuf>)>;

fn files(root: &Path) -> Result<Vec<PathBuf>> {
  let mut todo = vec![root.to_owned()];
  let mut result = Vec::new();
  while let Some(dir) = todo.pop() {
    for item in fs::read_dir(dir)? {
      let entry = item?;
      let kind = entry.file_type()?;
      if kind.is_dir() {
        todo.push(entry.path())
      } else if kind.is_file() {
        result.push(entry.path())
      }
    }
  }
  Ok(result)
}

fn object_id(path: &Path) -> Result<String> {
  let notes = checked(Command::new("readelf").arg("-n").arg(path))?;
  let id = notes.lines().find_map(|s| s.trim().strip_prefix("Build ID: ")).ok_or("missing ELF build ID")?;
  if id.is_empty() || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
    return Err("invalid build ID".into());
  }
  Ok(id.into())
}

fn profile_id(path: &Path) -> Result<String> {
  let info = checked(Command::new("llvm-profdata").args(["show", "--binary-ids"]).arg(path))?;
  let ids = info.split_once("Binary IDs:").ok_or("missing profile build ID")?.1.trim();
  if ids.is_empty() || !ids.bytes().all(|b| b.is_ascii_hexdigit()) {
    return Err("expected one profile build ID".into());
  }
  Ok(ids.into())
}

fn digest(path: &Path) -> Result<[u8; 32]> {
  let mut hash = Sha256::new();
  io::copy(&mut fs::File::open(path)?, &mut hash)?;
  Ok(hash.finalize().into())
}

fn objects() -> Result<BTreeMap<String, PathBuf>> {
  let mut objects = BTreeMap::<String, PathBuf>::new();
  for path in files(Path::new("coverage-work/target"))? {
    if path.extension().is_some_and(|ext| ext != "so") {
      continue;
    }
    if let Ok(id) = object_id(&path) {
      if let Some(prior) = objects.get(&id) {
        if digest(prior)? != digest(&path)? {
          return Err(format!("conflicting objects for build ID {id}").into());
        }
      } else {
        objects.insert(id, path);
      }
    }
  }
  Ok(objects)
}

fn owners() -> Result<BTreeMap<PathBuf, String>> {
  let mut launches = BTreeMap::new();
  for item in fs::read_dir("coverage-work/raw")? {
    let dir = item?.path();
    if !dir.is_dir() {
      continue;
    }
    if !dir.join("completed").is_file() {
      return Err(format!("incomplete launch {}", dir.display()).into());
    }
    let owner = fs::read_to_string(dir.join("owner"))?;
    launches.insert(dir, object_id(Path::new(&owner))?);
  }
  Ok(launches)
}

pub(super) fn discover() -> Result<(Groups, bool)> {
  let objects = objects()?;
  let mut owners = owners()?;
  let mut complete = !owners.is_empty();
  let mut groups = Groups::new();
  let mut seen = BTreeSet::new();
  for path in files(Path::new("coverage-work"))? {
    if path.extension().is_none_or(|ext| ext != "profraw") {
      continue;
    }
    let id = match profile_id(&path) {
      | Ok(id) => id,
      | Err(e) => {
        log(&format!("unidentified {}: {e}", path.display()))?;
        complete = false;
        continue;
      },
    };
    let Some(binary) = objects.get(&id) else {
      log(&format!("unowned {id} {}", path.display()))?;
      complete = false;
      continue;
    };
    let named = path.file_name().unwrap().to_string_lossy().starts_with(&format!("{id}-"));
    if !named || !seen.insert(path.clone()) {
      log(&format!("wrong profile name {}", path.display()))?;
      complete = false;
      continue;
    }
    let dir = path.parent().ok_or("missing raw parent")?;
    if owners.get(dir) == Some(&id) {
      owners.remove(dir);
    }
    log(&format!("{id}\t{}\t{}", binary.display(), path.display()))?;
    groups.entry(id).or_insert_with(|| (binary.clone(), Vec::new())).1.push(path);
  }
  for (dir, id) in &owners {
    log(&format!("missing launch {id} {}", dir.display()))?;
  }
  Ok((groups, complete && owners.is_empty()))
}

pub(super) fn dense(id: &str, profiles: &[PathBuf], index: &Path) -> Result<()> {
  checked(Command::new("llvm-profdata").arg("merge").args(profiles).arg("-o").arg(index))?;
  if !aligned(
    !profiles.is_empty(),
    profiles.iter().all(|p| p.file_name().unwrap().to_string_lossy().starts_with(&format!("{id}-"))),
    profile_id(index)? == id,
  ) {
    return Err("indexed build ID does not match the object".into());
  }
  Ok(())
}
