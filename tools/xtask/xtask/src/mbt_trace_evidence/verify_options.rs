// SPDX-License-Identifier: Apache-2.0
//! CLI options for `xtask mbt-trace-evidence` (#1982).
use std::{collections::BTreeMap, path::PathBuf};

use super::shard_filter::{parse_unit_owner, ShardSpec};

const USAGE: &str =
  "usage: xtask mbt-trace-evidence --evidence <jsonl-path> --root <repo-root> [--job <job>] [--shard \
                     <K/N>] [--lists <dir>] [--unit-owner <UNIT=SHARD>]";

/// Parsed CLI options for `mbt-trace-evidence`.
pub(super) struct VerifyOptions {
  pub(super) evidence:    PathBuf,
  pub(super) root:        PathBuf,
  pub(super) job:         Option<String>,
  pub(super) shard:       Option<ShardSpec>,
  pub(super) lists:       Option<PathBuf>,
  pub(super) unit_owners: BTreeMap<String, usize>,
}

/// Parses CLI arguments after the `mbt-trace-evidence` subcommand name.
pub(super) fn parse_options(args: &[String]) -> Result<VerifyOptions, String> {
  let mut evidence: Option<PathBuf> = None;
  let mut root: Option<PathBuf> = None;
  let mut job: Option<String> = None;
  let mut shard: Option<ShardSpec> = None;
  let mut lists: Option<PathBuf> = None;
  let mut unit_owners = BTreeMap::new();
  let mut idx = 0;
  while idx < args.len() {
    let raw = args[idx].as_str();
    let (flag, inline) = match raw.split_once('=') {
      | Some((left, right)) => (left, Some(right)),
      | None => (raw, None),
    };
    let next_val = |idx: &mut usize| -> Result<String, String> {
      if let Some(val) = inline {
        if val.is_empty() {
          return Err(format!("empty value for `{flag}`\n{USAGE}"));
        }
        *idx += 1;
        return Ok(val.to_owned());
      }
      let val = args.get(*idx + 1).ok_or_else(|| format!("missing value for `{flag}`\n{USAGE}"))?;
      *idx += 2;
      Ok(val.clone())
    };
    match flag {
      | "--evidence" => evidence = Some(PathBuf::from(next_val(&mut idx)?)),
      | "--root" => root = Some(PathBuf::from(next_val(&mut idx)?)),
      | "--job" => job = Some(next_val(&mut idx)?),
      | "--shard" => shard = Some(ShardSpec::parse(&next_val(&mut idx)?)?),
      | "--lists" => lists = Some(PathBuf::from(next_val(&mut idx)?)),
      | "--unit-owner" => {
        let (unit, owner) = parse_unit_owner(&next_val(&mut idx)?)?;
        unit_owners.insert(unit, owner);
      },
      | other => return Err(format!("unknown argument `{other}`\n{USAGE}")),
    }
  }
  let evidence = evidence.ok_or_else(|| format!("missing required `--evidence`\n{USAGE}"))?;
  let root = root.ok_or_else(|| format!("missing required `--root`\n{USAGE}"))?;
  Ok(VerifyOptions { evidence, root, job, shard, lists, unit_owners })
}
