// SPDX-License-Identifier: Apache-2.0

use crate::Limits;

#[derive(Clone, Copy, Debug)]
pub struct ReconcileOptions<'a> {
  pub limits: Limits<'a>,
  pub act: bool,
}
