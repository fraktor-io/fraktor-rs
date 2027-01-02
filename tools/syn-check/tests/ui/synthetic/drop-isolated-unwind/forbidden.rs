//! Each marked line has one finding for each name.

impl<T: Clone, K> Stage<T, K> {
  // The `Clone` of the user
  fn clones_itself(value: T) { //~ value
    self.push(value.clone());
    self.push(value);
  }

  fn clones_what_it_borrows(value: &T, f: impl FnOnce(T)) { //~ f
    f(value.clone());
  }

  fn clones_through_a_cast(shared: &SharedMessage, kept: K) { //~ kept
    self.keep(shared.cast.copy(&shared.message), kept);
  }

  fn clones_in_a_closure(value: &T, f: impl FnOnce(T)) { //~ f
    self.with(|| f(value.clone()));
  }

  fn clones_in_a_macro(value: &T, kept: K) { //~ kept
    vec![value.clone()];
  }

  // A container clones what it holds
  fn clones_its_option(value: Option<T>) { //~ value
    self.push(value.clone());
    self.push(value);
  }

  fn clones_a_vector(values: &Vec<T>, f: impl FnOnce(Vec<T>)) { //~ f
    f(values.clone());
  }

  fn clones_a_result(outcome: &Result<T, ActorError>, kept: K) { //~ kept
    self.keep(outcome.clone(), kept);
  }

  fn clones_a_pair(pair: &(u64, T), kept: K) { //~ kept
    self.keep(pair.clone(), kept);
  }

  fn clones_an_array(both: &[T; 2], kept: K) { //~ kept
    self.keep(both.clone(), kept);
  }

  fn clones_deeper(table: &HashMap<u64, Option<Box<[T]>>>, kept: K) { //~ kept
    self.keep(table.clone(), kept);
  }

  fn clones_what_an_option_borrows(value: Option<&T>, f: impl FnOnce(Option<T>)) { //~ f
    f(value.cloned());
  }

  fn clones_what_is_in_a_guard(value: &DropOneByOne<Option<T>>, kept: K) { //~ kept
    self.keep(value.clone(), kept);
  }

  // A panic that is thrown again
  fn throws_again(f: impl FnMut()) { //~ f
    if let Err(failure) = catch_unwind(AssertUnwindSafe(&mut f)) {
      resume_unwind(failure);
    }
  }

  fn throws_in_a_closure(f: impl FnOnce() -> T, kept: K) -> T { //~ f kept
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|failure| panic::resume_unwind(failure))
  }

  fn throws_a_new_payload(error: ActorError) { //~ error
    resume_panic(Box::new(error));
  }

  fn throws_next_to_another(payload: PanicPayload, kept: K) { //~ kept
    resume_panic(payload);
  }

  // A closure that a sender may not call
  fn sends(message: Message, sender: ActorRef) { //~ message
    recipient.catch_send(&mailbox, || self.queue(message, sender));
  }

  fn refuses(send: impl FnOnce()) { //~ send
    mailbox.refuse_late_on_unwind(recipient, send);
  }

  // The guard gets the result of the closure, and not the closure
  fn calls_in_a_guard(body: impl FnOnce() -> T) -> T { //~ body
    assert!(self.is_open());
    DropOneByOne(Some(body())).take()
  }

  fn calls_in_a_guard_and_throws(body: impl FnOnce() -> T) { //~ body
    let value = UserValue::new(body());
    resume_unwind(failure);
  }

  // The first use is no guard
  fn guards_one_only(f: impl FnOnce(), g: impl FnOnce()) { //~ g
    let f = UserValue::new(f);
    resume_unwind(failure);
  }

  fn guards_too_late(f: impl FnOnce()) { //~ f
    self.look_at(&f);
    let f = UserValue::new(f);
    resume_unwind(failure);
  }
}

// The closure holds the value without a guard until somebody calls it
impl<T: Clone, K> Stage<T, K> {
  fn guards_in_a_closure(value: &T, f: impl FnOnce()) { //~ f
    let task = move || {
      let f = UserValue::new(f);
      (f.into_inner())()
    };
    value.clone();
    drop(task);
  }

  fn guards_in_a_sent_closure(message: Message) { //~ message
    recipient.catch_send(&mailbox, move || self.queue(UserValue::new(message)));
  }

  fn guards_in_a_future(value: &T, f: impl FnOnce()) { //~ f
    let task = async move {
      let f = UserValue::new(f);
      (f.into_inner())()
    };
    value.clone();
    drop(task);
  }

  // The operation runs in another closure than the guard
  fn guards_in_another_closure(value: &T, f: impl FnOnce()) { //~ f
    let task = move || {
      let f = UserValue::new(f);
    };
    let trigger = move || value.clone();
    trigger();
    drop(task);
  }

  fn guards_in_another_future(value: &T, f: impl FnOnce()) { //~ f
    let task = async move { UserValue::new(f) };
    let trigger = move || value.clone();
    trigger();
  }

  fn guards_in_an_inner_closure(value: &T, f: impl FnOnce()) { //~ f
    spawn(move || {
      let task = move || UserValue::new(f);
      value.clone();
    });
  }

  // The guard gets another value
  fn guards_its_clone(value: T) { //~ value
    let copy = UserValue::new(value.clone());
    self.push(value);
  }

  fn guards_a_reference(kept: K) { //~ kept
    let look = UserValue::new(Look::at(&kept));
    resume_unwind(failure);
  }

  fn asserts_next_to_a_reference(kept: K) { //~ kept
    let look = UserValue::new(Look::at(&kept));
    assert!(look.is_open());
  }

  // The guard comes behind the operation
  fn guards_behind_a_clone(value: &T, f: impl FnOnce(T)) { //~ f
    let copy = value.clone();
    let f = UserValue::new(f);
    (f.into_inner())(copy);
  }

  fn guards_behind_a_rethrow(f: impl FnOnce()) { //~ f
    if let Err(failure) = self.look() {
      resume_unwind(failure);
    }
    let f = UserValue::new(f);
  }

  fn guards_behind_a_sender(message: Message, kept: K) { //~ kept
    let message = UserValue::new(message);
    recipient.catch_send(&mailbox, || self.queue(message.into_inner()));
    self.keep(DropOneByOne(Some(kept)));
  }

  fn guards_behind_a_clone_in_the_closure(value: &T, f: impl FnOnce()) { //~ f
    spawn(move || {
      value.clone();
      UserValue::new(f)
    });
  }

  /// The guard gets its value when all of its argument is there.
  fn clones_in_the_guard(value: &T, f: impl FnOnce()) { //~ f
    let both = UserValue::new(Both::of(f, value.clone()));
  }

  /// The closure runs before the guard is there.
  fn calls_a_closure_in_the_guard(value: &T, f: impl FnOnce()) { //~ f
    let held = UserValue::new((move || {
      value.clone();
      f
    })());
  }

  fn hands_a_closure_to_a_call_in_the_guard(value: &T, f: impl FnOnce()) { //~ f
    let held = DropOneByOne(self.look().map(move |_| (f, value.clone())));
  }

  fn guards_its_closure_behind_a_clone(value: &T, f: impl FnOnce()) { //~ f
    value.clone();
    let task = UserValue::new(move || f());
  }

  fn guards_behind_an_assertion(f: impl FnOnce()) { //~ f
    assert!(self.is_open());
    let f = UserValue::new(f);
  }

  fn guards_in_a_closure_and_asserts(f: impl FnOnce()) { //~ f
    let task = move || UserValue::new(f);
    assert!(self.is_open());
  }

  fn guards_deeper_in_a_closure(kept: K) { //~ kept
    let task = move || run(|| DropOneByOne(Some(kept)));
    resume_unwind(failure);
  }
}

// A `let` opens a guard and is no guard itself (#4224)
impl<T: Clone, K> Stage<T, K> {
  fn helper_that_opens_the_guard(message: UserValue<Message>, sender: ActorRef) {
    let message = message.into_inner(); //~ message
    recipient.catch_send(&mailbox, || self.queue(message, sender));
  }

  fn helper_that_opens_it_in_a_larger_expression(message: UserValue<Message>) {
    let message = if self.is_open() { //~ message
      self.verified(message.into_inner())
    } else {
      message.into_inner().without_routing_head()
    };
    recipient.catch_send(&mailbox, || self.queue(message));
  }

  fn helper_that_renames_it(value: &T, kept: DropOneByOne<Vec<K>>) {
    let raw = kept.into_inner(); //~ raw
    self.keep_all(value.clone(), raw);
  }

  fn helper_that_names_the_type(kept: UserValue<K>) {
    let raw: K = kept.into_inner(); //~ raw
    resume_unwind(failure);
  }

  fn opens_its_own_guard(message: Message) {
    let message = UserValue::new(message);
    self.look_at(&message);
    let message = message.into_inner(); //~ message
    recipient.catch_send(&mailbox, || self.queue(message));
  }

  // The form of the statement counts, and no other statement
  fn wraps_in_the_next_statement(message: UserValue<Message>) {
    let message = message.into_inner().without_routing_head(); //~ message
    let message = UserValue::new(message);
    recipient.catch_send(&mailbox, || self.queue(message.into_inner()));
  }

  fn opens_it_without_an_operation(kept: UserValue<K>) {
    let kept = kept.into_inner(); //~ kept
    self.keep(kept);
  }

  fn opens_it_in_a_closure(kept: UserValue<K>) {
    self.with(move || {
      let kept = kept.into_inner(); //~ kept
      resume_unwind(failure);
    });
  }
}

trait Provided {
  fn provided<T>(value: T) { //~ value
    resume_unwind(failure);
  }
}
