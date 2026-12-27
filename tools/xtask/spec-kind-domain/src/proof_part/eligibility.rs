// SPDX-License-Identifier: Apache-2.0
/// Verdict on a spec that names a `proof_part_of`: a proof part, or the first rule it breaks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Eligibility {
  /// Every rule holds.
  Eligible,
  /// The spec has not one entry under its name.
  EntryNotSole,
  /// `proof_part_of` is no normalized path of a `.qnt` file.
  ParentMalformed,
  /// The parent does not exist.
  ParentMissing,
  /// The spec names itself.
  ParentItself,
  /// `max_steps` is not 1.
  StepsNotOne,
  /// `full_max_steps` is there and not 1.
  FullStepsNotOne,
  /// The parent has not one entry under its name.
  ParentEntryNotSole,
  /// The parent is a proof part.
  ParentIsPart,
  /// The part or its parent is no `impl` spec.
  NotImpl,
  /// The part declares a `var` or a `run`.
  OwnDeclaration,
  /// The part does not import its parent directly.
  ParentNotImported,
  /// The part imports state that its parent does not import.
  ForeignState,
}
