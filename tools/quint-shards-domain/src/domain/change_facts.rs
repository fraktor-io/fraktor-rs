/// What the changed paths of a run touch, as `quint_changes.classify` and the
/// workflow path in `quint_pr_shards.checks_all` read them.
#[derive(Clone, Copy, Debug)]
pub struct ChangeFacts {
  /// A registration or a planner file (`quint_changes.REGISTRY`) changed.
  pub registry: bool,
  /// `.github/workflows/quint-verify.yml` changed.
  pub workflow: bool,
}

impl ChangeFacts {
  /// Every spec is checked, and the plan records it, so a shard job that
  /// decided otherwise rejects the plan.
  pub fn checks_all(self) -> bool {
    self.registry || self.workflow
  }
}
