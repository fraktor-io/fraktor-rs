-- SPDX-License-Identifier: Apache-2.0
import CrateMaturity.Types

namespace CrateMaturity.Spec
open crate_boundary_domain.maturity

/-- `contractHolds` in `tools/xtask/specs/boundary/crate_maturity_boundary.qnt:19-30`,
from the ordered rubric in `website/docs/common/crate-status-matrix.md:41-52`.
Half the counted suites must be green. An empty denominator never qualifies. -/
def contractHolds (layers : Layers) (green counted examples : Nat) (level : Maturity) : Prop :=
  let runnable := layers = .Bundled ∧ 0 < examples
  let ready := 5 ≤ examples ∧ 0 < counted ∧ counted ≤ 2 * green
  match level with
  | .Usable => runnable ∧ ready
  | .Beta => runnable ∧ ¬ready
  | .InProgress => layers ≠ .DomainOnly ∧ ¬runnable
  | .DomainOnly => layers = .DomainOnly

end CrateMaturity.Spec
