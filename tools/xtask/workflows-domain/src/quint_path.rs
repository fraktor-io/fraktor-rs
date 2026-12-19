// SPDX-License-Identifier: Apache-2.0
//! Whether a CI line that replays Quint through quint-connect runs the quint `npm ci` pins (#1819).
//! quint-connect 0.1.2 spawns the bare command `quint`, so the replay runs the first `quint` on
//! `PATH`. Modelled in `tools/xtask/specs/quint_path.qnt`.

/// Where one run line finds `quint`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QuintPath {
  /// The line starts with `PATH="$PWD/node_modules/.bin:$PATH" `.
  Pinned,
  /// The line keeps the `PATH` of the runner.
  Inherited,
}

/// The quint a runner provides after `npm ci`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QuintInstall {
  /// Only `node_modules/.bin/quint`, as on `ubuntu-latest`.
  NodeModules,
  /// `node_modules/.bin/quint` and a global quint on `PATH`, as on the self-hosted image.
  NodeModulesAndGlobal,
}

/// The quint a replay runs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResolvedQuint {
  /// The quint `package.json` pins.
  Pinned,
  /// Whatever quint the runner image provides.
  Global,
  /// None: quint-connect fails with "Failed to execute Quint command".
  Missing,
}

/// One CI line that runs `scripts/mbt_test_selection.py` for a job and step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SelectionLine {
  /// Whether an MBT registration of mode `quint-connect` names the line's job and step.
  pub replays_quint: bool,
  pub path:          QuintPath,
}

/// The quint a line with `path` runs on a runner with `install`.
pub fn resolve(path: QuintPath, install: QuintInstall) -> ResolvedQuint {
  match (path, install) {
    | (QuintPath::Pinned, _) => ResolvedQuint::Pinned,
    | (QuintPath::Inherited, QuintInstall::NodeModules) => ResolvedQuint::Missing,
    | (QuintPath::Inherited, QuintInstall::NodeModulesAndGlobal) => ResolvedQuint::Global,
  }
}

fn is_pinned(resolved: ResolvedQuint) -> bool {
  matches!(resolved, ResolvedQuint::Pinned)
}

/// A line that replays Quint runs the pinned quint on every runner kind; a line that replays no
/// Quint is not constrained. Proved in `tools/lean/WorkflowsPolicy.lean`.
pub fn runs_pinned_quint(line: SelectionLine) -> bool {
  !line.replays_quint
    || (is_pinned(resolve(line.path, QuintInstall::NodeModules))
      && is_pinned(resolve(line.path, QuintInstall::NodeModulesAndGlobal)))
}
