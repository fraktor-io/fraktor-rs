//! Nothing here is a finding.

impl<T: Clone, K, N: Copy> Stage<T, K, N> {
  // Guarded first
  fn guarded_clone(value: &T, f: impl FnOnce(T)) {
    let f = UserValue::new(f);
    let copy = value.clone();
    (f.into_inner())(copy);
  }

  fn guarded_rethrow(f: impl FnMut() -> T, kept: K) -> T {
    let (mut f, kept) = (UserValue::new(f), DropOneByOne(Some(kept)));
    catch_unwind(AssertUnwindSafe(|| f.call())).unwrap_or_else(|failure| resume_unwind(failure))
  }

  fn guarded_send(message: Message, sender: ActorRef) {
    let message = UserValue::new(message);
    recipient.catch_send(&mailbox, || self.queue(message.into_inner(), sender));
  }

  fn guarded_before_the_call(body: impl FnOnce() -> T) -> T {
    let body = UserValue::new(body);
    assert!(self.is_open());
    DropOneByOne(Some((body.into_inner())())).take()
  }

  /// `drop-isolated-local` reports this one.
  fn asserts_without_a_guard(f: impl FnOnce()) {
    assert!(self.is_open());
    f();
  }

  // No user value is taken
  fn takes_none(&self, value: &T, id: u64, limit: N) -> T {
    resume_if(self.is_failed(), || resume_unwind(failure));
    value.clone()
  }

  // What is thrown again is no longer held
  fn hands_over(payload: PanicPayload) -> ! {
    resume_unwind(payload)
  }

  // The `Clone` of a handle runs no code of the user
  fn clones_a_handle(message: Message, kept: K) {
    self.send(message.clone());
    self.sender.clone();
    self.keep(kept);
  }

  fn clones_a_number(limit: N, kept: K) {
    self.limit(limit.clone());
    self.keep(kept);
  }

  // The `Clone` of a container of handles, numbers or references runs no code of the user
  fn clones_a_shared_value(value: &Arc<T>, all: &Option<Arc<Vec<T>>>, kept: K) {
    self.share(value.clone(), all.clone());
    self.keep(kept);
  }

  fn clones_what_only_names_it(weak: &Vec<Weak<T>>, target: &Option<ActorRef<T>>, marker: &PhantomData<T>, kept: K) {
    self.look_at(weak.clone(), target.clone(), marker.clone());
    self.keep(kept);
  }

  fn clones_plain_containers(limit: &Option<usize>, limits: &Vec<N>, pair: &(u64, String), kept: K) {
    self.limit(limit.clone(), limits.clone(), pair.clone());
    self.keep(kept);
  }

  fn clones_a_container_of_messages(messages: &Vec<Message>, kept: K) {
    self.send_all(messages.clone());
    self.keep(kept);
  }

  fn copies_references(value: Option<&T>, values: &[T], kept: K) {
    self.look_at(value.clone(), values.clone());
    self.keep(kept);
  }

  fn clones_a_handle_of_this_workspace(flow: &Flow<T>, kept: K) {
    self.run(flow.clone());
    self.keep(kept);
  }

  fn guarded_clone_of_an_option(value: Option<T>, f: impl FnOnce(Option<T>)) {
    let (value, f) = (UserValue::new(value), UserValue::new(f));
    let copy = UserValue::new(value.clone());
    (f.into_inner())(copy.into_inner());
  }

  // A catcher that does not throw again
  fn catches(f: impl FnOnce()) {
    catch_unwind(AssertUnwindSafe(f));
  }

  fn copies_itself(config: Config, kept: K) {
    config.copy();
    self.keep(kept);
  }

  // A guard in front of the closure, and one around it
  fn guarded_for_a_closure(value: &T, f: impl FnOnce()) {
    let f = UserValue::new(f);
    let task = move || (f.into_inner())();
    value.clone();
  }

  fn guarded_with_its_closure(value: &T, f: impl FnOnce()) {
    let task = UserValue::new(move || f());
    value.clone();
  }

  // The panic starts in the closure, behind the guard
  fn guards_and_throws_in_a_closure(f: impl FnMut()) {
    spawn(move || {
      let mut f = UserValue::new(f);
      catch_unwind(AssertUnwindSafe(|| f.call())).unwrap_or_else(|failure| resume_unwind(failure));
    });
  }

  // The same for an `async move` block
  fn guarded_for_a_future(value: &T, f: impl FnOnce()) {
    let f = UserValue::new(f);
    let task = async move { (f.into_inner())() };
    value.clone();
  }

  fn guarded_with_its_future(value: &T, f: impl FnOnce()) {
    let task = UserValue::new(async move { f() });
    value.clone();
  }

  fn guards_and_throws_in_a_future(f: impl FnMut()) {
    spawn(async move {
      let mut f = UserValue::new(f);
      catch_unwind(AssertUnwindSafe(|| f.call())).unwrap_or_else(|failure| resume_unwind(failure));
    });
  }

  // The inner closure runs behind the guard of the outer one
  fn guards_around_an_inner_closure(value: &T, f: impl FnOnce()) {
    spawn(move || {
      let f = UserValue::new(f);
      run(move || value.clone());
    });
  }

  // The argument with the guard is there before the sender runs
  fn guards_in_the_argument(f: impl FnOnce()) {
    recipient.catch_send(&mailbox, UserValue::new(f));
  }

  fn guards_in_front_of_a_clone(value: &T, f: impl FnOnce()) {
    let both = (UserValue::new(f), value.clone());
  }

  // What the closure in a guard does, runs behind the guard
  fn guards_a_closure_that_throws(f: impl FnOnce() -> Option<T>) {
    let f = DropOneByOne(Some(move || f().unwrap_or_else(|| panic!("nothing"))));
    let g = UserValue::new(move || resume_unwind(failure));
  }

  fn guards_a_closure_that_throws_again(f: impl FnOnce()) {
    let f = UserValue::new(move || {
      catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|failure| resume_unwind(failure));
    });
  }

  fn guards_a_boxed_closure(value: &T, f: impl FnOnce(T)) {
    let f = DropOneByOne(Some(Box::new(move || f(value.clone())) as Box<dyn FnOnce()>));
  }

  // The value stays in its guard until it is used
  fn helper_that_keeps_the_guard(message: UserValue<Message>, sender: ActorRef) {
    recipient.catch_send(&mailbox, || self.queue(message.into_inner(), sender));
  }

  // The statement that opens the guard makes the next one
  fn helper_that_wraps_again(message: UserValue<Message>) {
    let message = UserValue::new(if self.is_open() {
      message.into_inner()
    } else {
      message.into_inner().without_routing_head()
    });
    recipient.catch_send(&mailbox, || self.queue(message.into_inner()));
  }

  fn helper_that_wraps_all_of_them(kept: DropOneByOne<Vec<K>>) {
    let all: DropOneByOne<Vec<K>> = DropOneByOne(kept.into_inner());
    resume_unwind(failure);
  }

  // The variable has another name, and gets what a call returns
  fn hands_it_to_a_call(value: &T, message: UserValue<Message>) {
    let is_taken = self.take(message.into_inner());
    let copy = value.clone();
  }

  // No guard of a user value
  fn opens_a_cell(value: &T, count: Cell<u64>) {
    let count = count.into_inner();
    let copy = value.clone();
  }
}
