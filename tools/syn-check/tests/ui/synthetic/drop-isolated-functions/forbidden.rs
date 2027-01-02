//! Each marked line has one finding for each name.

type Notify = Arc<dyn Fn(u64) + Send + Sync>;

// Two functions
struct Boxed {
  first: Box<dyn Fn(u64) + Send>, //~ first
  second: Box<dyn FnOnce() + Send>, //~ second
}

struct Shared {
  first: Arc<dyn Fn(u64) + Send + Sync>, //~ first
  limit: usize,
  second: Option<Arc<Mutex<dyn FnMut() + Send>>>, //~ second
}

struct Aliased {
  first: Notify, //~ first
  second: Option<Notify>, //~ second
}

struct Bounded<F: Fn(u64), G>
where
  G: FnMut(),
{
  first: F, //~ first
  second: G, //~ second
}

/// The bound is written at the `impl` only.
struct BoundedLater<P, Q> {
  first: P, //~ first
  second: Q, //~ second
}

impl<P: Fn(u64), Q: Fn()> BoundedLater<P, Q> {}

// A function next to another user value
struct WithValue<T> {
  on_message: Arc<dyn Fn(&T) + Send + Sync>, //~ on_message
  initial: T, //~ initial
}

struct WithMessage {
  matcher: CompletionMatcher, //~ matcher
  reply: Message, //~ reply
}

struct Tuple(Box<dyn Fn()>, Box<dyn Any + Send>); //~ 0 1

enum Step<T> {
  Idle,
  Run { action: Box<dyn FnOnce() -> T>, failure: ActorError }, //~ action failure
}

// One guard is not enough for three values
struct OneGuard<T> {
  first: UserValue<Box<dyn Fn(&T)>>,
  second: Box<dyn Fn(&T)>, //~ second
  value: T, //~ value
}

// What one `move` closure takes
fn two_functions(tell: impl Fn(u64), fail: impl Fn(u64)) -> impl Fn(u64) {
  move |value| if value > 0 { tell(value) } else { fail(value) } //~ tell fail
}

fn a_function_and_a_value<T: Clone>(done: T, fail: Box<dyn Fn(u64) -> T>) -> impl Fn(Option<u64>) -> T {
  wrap(move |signal| match signal { //~ done fail
    | Some(error) => fail(error),
    | None => done.clone(),
  })
}

fn bounded<F, T>(f: F, value: T)
where
  F: FnOnce(T),
{
  spawn(move || f(value)); //~ f value
}

fn in_a_macro<T>(f: impl Fn(&T), value: T) -> impl Fn() {
  move || select!(ready => f(&value)) //~ f value
}

/// The inner closure takes them out of the outer one.
fn nested(f: impl Fn(), g: impl Fn()) {
  spawn(move || { //~ f g
    spawn(move || {
      f();
      g();
    })
  });
}

// A function behind a name
fn aliased(f: Notify, g: Notify) -> impl Fn(u64) {
  move |id| { //~ f g
    f(id);
    g(id);
  }
}

fn held_elsewhere(matcher: CompletionMatcher, reply: Message) {
  spawn(move || matcher.complete(reply)); //~ matcher reply
}

// The function or the method bounds what a pointer holds
fn boxed<F: Fn(), M>(f: Box<F>, message: M) {
  spawn(move || send(f, message)); //~ f message
}

impl<M> Stage<M> {
  fn boxed_later<H>(f: Option<Box<H>>, message: M)
  where
    H: FnOnce(M),
  {
    spawn(move || send(f, message)); //~ f message
  }
}

fn held_code(f: Option<impl Fn()>, message: Message) {
  spawn(move || send(f, message)); //~ f message
}

// The closure may drop before it makes the guards
fn guarded_inside(f: impl Fn(), g: impl Fn()) -> impl FnOnce() {
  move || { //~ f g
    let f = UserValue::new(f);
    let g = UserValue::new(g);
    f();
    g();
  }
}

fn guarded_around(f: impl Fn(&Message), message: Message) -> UserValue<impl Fn()> {
  UserValue::new(move || f(&message)) //~ f message
}

fn guarded_in_the_inner_one(f: impl Fn(), g: impl Fn()) {
  spawn(move || { //~ f g
    run(|| {
      let (f, g) = (UserValue::new(f), UserValue::new(g));
      f();
      g();
    })
  });
}

// What one `async move` block takes, which nobody may poll
fn in_a_future(f: impl Fn(), g: impl Fn()) -> impl Future<Output = ()> {
  async move { //~ f g
    f();
    g();
  }
}

fn in_a_spawned_future<T>(matcher: CompletionMatcher, value: T) {
  spawn(async move { matcher.complete(value).await }); //~ matcher value
}

fn guarded_in_the_future(f: impl Fn(), g: impl Fn()) {
  spawn(async move { //~ f g
    let (f, g) = (UserValue::new(f), UserValue::new(g));
    f();
    g();
  });
}

/// The block takes them out of the closure.
fn in_a_future_of_a_closure(f: impl Fn(), g: impl Fn()) {
  spawn(move || async move { //~ f g
    f();
    g();
  });
}

/// The closure takes them out of the block.
fn in_a_closure_of_a_future(f: impl Fn(), g: impl Fn()) {
  spawn(async move { //~ f g
    run(move || {
      f();
      g();
    })
  });
}
