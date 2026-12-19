// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::{BTreeMap, HashMap, HashSet},
  env,
  io::{self, BufRead, BufReader, Error, Read, Write},
  process::{Child, ChildStdin, ChildStdout, Command, Stdio},
};

use xtask_domain::script_source::FileMode;

#[cfg(test)]
#[path = "script_tree_test.rs"]
mod tests;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Entry {
  pub(super) mode:      FileMode,
  pub(super) id:        String,
  pub(super) available: bool,
}

pub(super) struct Snapshot {
  pub(super) tree:             String,
  pub(super) entries:          BTreeMap<String, Entry>,
  pub(super) missing_subtrees: BTreeMap<String, String>,
}

// A missing response has no payload. Other frame errors leave the stream unusable.
fn frame(input: &mut impl BufRead, id: &str, kind: &str) -> io::Result<Option<Vec<u8>>> {
  let mut header = String::new();
  input.read_line(&mut header)?;
  if header == format!("{id} missing\n") {
    return Ok(None);
  }
  let prefix = format!("{id} {kind} ");
  let len = header
    .strip_prefix(&prefix)
    .and_then(|s| s.strip_suffix('\n'))
    .and_then(|n| n.parse::<u64>().ok())
    .ok_or_else(|| Error::other(format!("expected {kind} {id}, received {header:?}")))?;
  let mut data = Vec::new();
  let mut body = input.take(len);
  if kind == "blob" {
    io::copy(&mut body, &mut io::sink())?;
  } else if len <= 64 * 1024 * 1024 {
    body.read_to_end(&mut data)?;
  } else {
    return Err(Error::other("commit or tree too large"));
  }
  let mut end = [0];
  if body.limit() != 0 || input.read(&mut end)? != 1 || end != *b"\n" {
    return Err(Error::other(format!("truncated {kind} {id}")));
  }
  Ok(Some(data))
}

pub(super) struct Objects {
  request:   ChildStdin,
  response:  BufReader<ChildStdout>,
  available: HashMap<String, bool>,
}

impl Objects {
  fn get(&mut self, id: &str, kind: &str) -> io::Result<Option<Vec<u8>>> {
    writeln!(self.request, "{id}")?;
    self.request.flush()?;
    frame(&mut self.response, id, kind)
  }

  fn required(&mut self, id: &str, kind: &str) -> io::Result<Vec<u8>> {
    self.get(id, kind)?.ok_or_else(|| Error::other(format!("{kind} object unavailable ({id})")))
  }

  fn root(&mut self, id: &str) -> io::Result<String> {
    let commit = self.required(id, "commit")?;
    let root = commit
      .strip_prefix(b"tree ")
      .and_then(|bytes| (bytes.get(40) == Some(&b'\n')).then(|| &bytes[..40]))
      .and_then(|s| std::str::from_utf8(s).ok())
      .filter(|s| super::oid(s))
      .ok_or_else(|| Error::other(format!("invalid tree for {id}")))?;
    Ok(root.to_ascii_lowercase())
  }

  fn blob_available(&mut self, id: &str) -> io::Result<bool> {
    if let Some(available) = self.available.get(id) {
      return Ok(*available);
    }
    let available = self.get(id, "blob")?.is_some();
    self.available.insert(id.to_owned(), available);
    Ok(available)
  }

  pub(super) fn snapshot(&mut self, commit: &str) -> io::Result<Snapshot> {
    let root = self.root(commit)?;
    let mut entries = BTreeMap::new();
    let mut missing_subtrees = BTreeMap::new();
    let mut pending = vec![(String::new(), root.clone())];
    while let Some((prefix, tree)) = pending.pop() {
      let bytes = if prefix.is_empty() {
        self.required(&tree, "tree")?
      } else {
        let Some(bytes) = self.get(&tree, "tree")? else {
          missing_subtrees.insert(prefix.trim_end_matches('/').to_owned(), tree);
          continue;
        };
        bytes
      };
      let mut rest = bytes.as_slice();
      let mut names = HashSet::new();
      while !rest.is_empty() {
        let (mode, name, id) = tree_entry(&mut rest)?;
        if !names.insert(name) {
          return Err(Error::other(format!("duplicate entry {name:?} in {tree}")));
        }
        let path = format!("{prefix}{name}");
        let mode = match mode {
          | "40000" => {
            pending.push((format!("{path}/"), id));
            continue;
          },
          | "100644" => FileMode::Regular,
          | "100755" => FileMode::Executable,
          | "120000" => FileMode::Symlink,
          | "160000" => FileMode::Gitlink,
          | _ => return Err(Error::other(format!("unsupported mode {mode:?} at {path:?}"))),
        };
        // Gitlinks refer to a commit in another repository. Symlinks are read as blobs.
        let available =
          mode == FileMode::Gitlink || self.blob_available(&id).map_err(|e| Error::other(format!("{path:?}: {e}")))?;
        entries.insert(path, Entry { mode, id, available });
      }
    }
    Ok(Snapshot { tree: root, entries, missing_subtrees })
  }
}

fn tree_entry<'a>(rest: &mut &'a [u8]) -> io::Result<(&'a str, &'a str, String)> {
  let bad = || Error::other("invalid or truncated tree entry");
  let nul = rest.iter().position(|&b| b == 0).ok_or_else(bad)?;
  let header = std::str::from_utf8(&rest[..nul]).map_err(|_| Error::other("unsupported non-UTF-8 path"))?;
  let (mode, name) = header.split_once(' ').ok_or_else(bad)?;
  let bytes = rest.get(nul + 1..nul + 21).ok_or_else(bad)?;
  if matches!(name, "" | "." | "..") || name.contains('/') || bytes == [0; 20] {
    return Err(bad());
  }
  *rest = &rest[nul + 21..];
  let id = bytes.iter().map(|b| format!("{b:02x}")).collect();
  Ok((mode, name, id))
}

fn git() -> Command {
  let mut git = Command::new("git");
  git
    .env_clear()
    .env("PATH", env::var_os("PATH").unwrap_or_default())
    .env("GIT_CONFIG_NOSYSTEM", "1")
    .env("GIT_CONFIG_GLOBAL", "/dev/null")
    .env("GIT_ALLOW_PROTOCOL", "")
    // Git 2.43 rejects `--no-lazy-fetch`. Git 2.44+ reads the same switch from this variable.
    .env("GIT_NO_LAZY_FETCH", "1")
    .arg("--no-replace-objects");
  git
}

pub(super) fn head() -> io::Result<String> {
  let output = git().args(["rev-parse", "--verify", "HEAD^{commit}"]).output()?;
  if !output.status.success() {
    return Err(Error::other(format!("git rev-parse HEAD: {}", String::from_utf8_lossy(&output.stderr).trim_end())));
  }
  std::str::from_utf8(&output.stdout)
    .ok()
    .and_then(|s| s.strip_suffix('\n'))
    .filter(|s| super::oid(s))
    .map(str::to_ascii_lowercase)
    .ok_or_else(|| Error::other("invalid HEAD commit"))
}

pub(super) fn read<T>(read: impl FnOnce(&mut Objects) -> io::Result<T>) -> io::Result<T> {
  let mut child = git().args(["cat-file", "--batch"]).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn()?;
  read_batch(&mut child, read)
}

fn read_batch<T>(child: &mut Child, read: impl FnOnce(&mut Objects) -> io::Result<T>) -> io::Result<T> {
  let request = child.stdin.take();
  let response = child.stdout.take();
  let result = (move || {
    let mut objects = Objects {
      request:   request.ok_or_else(|| Error::other("git cat-file stdin unavailable"))?,
      response:  BufReader::new(response.ok_or_else(|| Error::other("git cat-file stdout unavailable"))?),
      available: HashMap::new(),
    };
    let result = read(&mut objects)?;
    drop(objects.request);
    if !objects.response.fill_buf()?.is_empty() {
      return Err(Error::other("unexpected trailing Git output"));
    }
    Ok(result)
  })();
  if result.is_err() {
    let _termination = child.kill();
  }
  let status = child.wait();
  let result = result?;
  let status = status?;
  if !status.success() {
    return Err(Error::other(format!("git cat-file {status}")));
  }
  Ok(result)
}
