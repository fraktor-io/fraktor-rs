// SPDX-License-Identifier: Apache-2.0

#[cfg(test)]
#[path = "sequence_runner_test.rs"]
mod tests;

use std::path::Path;

use super::{FailureOutcome, PropertyConfig, ReplayError, RunSummary};
use crate::{
  corpus::{FailureRecord, SequenceCodec},
  rng::SplitMix64,
  shrink::{SequenceShrinker, Shrinkable},
};

/// Executes fixed-seed sequence property tests with automatic shrinking,
/// optional failing-sequence persistence, and deterministic replay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SequenceRunner {
  config: PropertyConfig,
}

impl SequenceRunner {
  /// Creates a runner using `config`.
  #[must_use]
  pub const fn new(config: PropertyConfig) -> Self {
    Self { config }
  }

  /// Returns the runner's configuration.
  #[must_use]
  pub const fn config(&self) -> &PropertyConfig {
    &self.config
  }

  /// Runs fixed-seed cases and shrinks any failing sequence by subsequence and element.
  ///
  /// # Errors
  ///
  /// Returns [`FailureOutcome`] containing the shrunk minimal failing sequence if any case fails.
  pub fn run<T, G, P>(&self, mut generator: G, mut property: P) -> Result<RunSummary, Box<FailureOutcome<T>>>
  where
    T: Shrinkable,
    G: FnMut(&mut SplitMix64, usize) -> Vec<T>,
    P: FnMut(&[T]) -> Result<(), String>,
  {
    let mut total_steps = 0;
    for case_index in 0..self.config.cases() {
      let seed = self.config.seed_for_case(case_index);
      let mut rng = SplitMix64::new(seed);
      let sequence = generator(&mut rng, self.config.steps_per_case());
      total_steps += sequence.len();
      if let Err(initial_failure) = property(&sequence) {
        let original_len = sequence.len();
        let shrinker = SequenceShrinker::new(self.config.shrink_budget());
        let report = shrinker.shrink_with_elements(sequence, initial_failure, &mut property);
        let failure = report.failure().to_owned();
        let steps = report.steps();
        let evaluations = report.evaluations();
        let record =
          FailureRecord::new(self.config.property_name(), seed, original_len, failure, report.into_minimal());
        return Err(Box::new(FailureOutcome::new(record, steps, evaluations, None, None)));
      }
    }
    Ok(RunSummary::new(self.config.cases(), total_steps))
  }

  /// Runs fixed-seed cases and shrinks any failing sequence by subsequence deletion only.
  ///
  /// # Errors
  ///
  /// Returns [`FailureOutcome`] containing the shrunk minimal failing sequence if any case fails.
  pub fn run_without_element_shrink<T, G, P>(
    &self,
    mut generator: G,
    mut property: P,
  ) -> Result<RunSummary, Box<FailureOutcome<T>>>
  where
    T: Clone,
    G: FnMut(&mut SplitMix64, usize) -> Vec<T>,
    P: FnMut(&[T]) -> Result<(), String>,
  {
    let mut total_steps = 0;
    for case_index in 0..self.config.cases() {
      let seed = self.config.seed_for_case(case_index);
      let mut rng = SplitMix64::new(seed);
      let sequence = generator(&mut rng, self.config.steps_per_case());
      total_steps += sequence.len();
      if let Err(initial_failure) = property(&sequence) {
        let original_len = sequence.len();
        let shrinker = SequenceShrinker::new(self.config.shrink_budget());
        let report = shrinker.shrink(sequence, initial_failure, &mut property);
        let failure = report.failure().to_owned();
        let steps = report.steps();
        let evaluations = report.evaluations();
        let record =
          FailureRecord::new(self.config.property_name(), seed, original_len, failure, report.into_minimal());
        return Err(Box::new(FailureOutcome::new(record, steps, evaluations, None, None)));
      }
    }
    Ok(RunSummary::new(self.config.cases(), total_steps))
  }

  /// Runs fixed-seed cases, shrinks any failure, and persists the minimal failing record
  /// when [`PropertyConfig::persist_path`] is configured.
  ///
  /// # Errors
  ///
  /// Returns [`FailureOutcome`] containing the shrunk minimal failing sequence and persistence status.
  pub fn run_and_persist<T, G, P>(&self, generator: G, property: P) -> Result<RunSummary, Box<FailureOutcome<T>>>
  where
    T: Shrinkable + SequenceCodec,
    G: FnMut(&mut SplitMix64, usize) -> Vec<T>,
    P: FnMut(&[T]) -> Result<(), String>,
  {
    let err = match self.run(generator, property) {
      | Ok(summary) => return Ok(summary),
      | Err(outcome) => outcome,
    };
    let Some(path) = self.config.persist_path() else {
      return Err(err);
    };
    let (persisted_to, persistence_error) = match err.record().write_to_path(path) {
      | Ok(()) => (Some(path.clone()), None),
      | Err(write_err) => (None, Some(write_err)),
    };
    Err(Box::new(FailureOutcome::new(
      err.record().clone(),
      err.shrink_steps(),
      err.shrink_evaluations(),
      persisted_to,
      persistence_error,
    )))
  }

  /// Replays an in-memory [`FailureRecord`] against `property`.
  ///
  /// # Errors
  ///
  /// Returns [`ReplayError::Reproduced`] when `property` fails on the recorded sequence.
  pub fn replay_record<T, P>(record: &FailureRecord<T>, mut property: P) -> Result<(), ReplayError>
  where
    P: FnMut(&[T]) -> Result<(), String>,
  {
    if let Err(actual_failure) = property(record.sequence()) {
      return Err(ReplayError::Reproduced {
        property: record.property().to_owned(),
        seed: record.seed(),
        minimal_len: record.sequence().len(),
        recorded_failure: record.failure().to_owned(),
        actual_failure,
      });
    }
    Ok(())
  }

  /// Reads a persisted [`FailureRecord`] from `path` and replays its sequence against `property`.
  ///
  /// # Errors
  ///
  /// Returns [`ReplayError::Persistence`] if reading or decoding fails, or
  /// [`ReplayError::Reproduced`] if replaying the sequence reproduces a failure.
  pub fn replay_file<T, P>(path: &Path, property: P) -> Result<FailureRecord<T>, ReplayError>
  where
    T: SequenceCodec,
    P: FnMut(&[T]) -> Result<(), String>,
  {
    let record = FailureRecord::<T>::read_from_path(path).map_err(ReplayError::Persistence)?;
    Self::replay_record(&record, property)?;
    Ok(record)
  }
}
