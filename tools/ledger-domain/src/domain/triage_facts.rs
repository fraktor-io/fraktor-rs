/// The `triage` mapping of a node, as far as the not_built rules read it.
/// A node whose `triage` is not a mapping has no `TriageFacts`.
#[derive(Clone, Copy, Debug)]
pub struct TriageFacts {
  pub kind_is_not_built: bool,
  pub reason_is_text:    bool,
}
