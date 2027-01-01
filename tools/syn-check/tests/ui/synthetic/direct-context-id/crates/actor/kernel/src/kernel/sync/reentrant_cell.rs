// The reentrant lock below `ShardBoundary` asks the host that it was given.
impl<T> ReentrantCell<T> {
  fn caller(&self) -> Option<usize> {
    OwnerRecord::named(self.host.context_id())
  }
}
