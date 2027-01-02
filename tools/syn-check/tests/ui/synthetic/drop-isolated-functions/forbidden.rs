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

// One field that holds the values side by side
struct Paired<F: Fn(), T> {
  pair: (F, T), //~ pair
}

struct Repeated {
  both: [Notify; 2], //~ both
}

struct Counted<const N: usize> {
  all: [Notify; N], //~ all
}

struct Nested<F: Fn(), T, U> {
  deep: ((F, T), U), //~ deep
}

struct NestedArrays {
  rows: [[Notify; 1]; 2], //~ rows
}

struct ArrayOfPairs<T> {
  pairs: [(Notify, T); 1], //~ pairs
}

struct HalfGuarded<T> {
  three: (UserValue<Notify>, Notify, T), //~ three
}

struct Wrapped<T> {
  pair: Option<Box<(Notify, T)>>, //~ pair
}

struct Positional<T>((Notify, T), usize); //~ 0

enum PairedStep<T> {
  Run((Box<dyn FnOnce()>, T)), //~ 0
  Retry { pair: (Notify, ActorError) }, //~ pair
}

/// Each field counts once, whatever it holds.
struct PairAndValue<T> {
  pair: (Notify, T), //~ pair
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

// The guard gets another value, and the closure still takes the parameter
fn guards_a_clone<F: Fn() + Clone>(f: F, g: impl Fn()) -> impl Fn() {
  let copy = UserValue::new(f.clone());
  move || { //~ f g
    f();
    g();
  }
}

fn guards_a_clone_of_a_part<T: Clone>(f: impl Fn(), held: Option<Box<T>>) {
  let copy = DropOneByOne(Some((*held).clone()));
  spawn(move || send(f, held)); //~ f held
}

fn guards_a_reference<T>(f: impl Fn(), value: T) {
  let look = UserValue::new(Look::at(&value));
  spawn(move || send(f, value)); //~ f value
}

fn guards_a_text<T: Debug>(f: impl Fn(), value: T, other: T) {
  let texts = UserValue::new((format!("{value:?}"), format!("{:?}", other)));
  spawn(move || send(f, value, other)); //~ f value other
}

// The future of an `async fn` takes every parameter, and the body runs at the first poll
async fn waits_and_calls<F, W>(
  limit: Duration,
  wait_for: impl FnOnce(Duration) -> W, //~ wait_for
  value: impl FnOnce() -> F, //~ value
) -> F {
  wait_for(limit).await;
  value()
}

async fn guards_in_an_async_fn<T>(f: impl Fn(T), value: T) { //~ f value
  let (f, value) = (UserValue::new(f), UserValue::new(value));
  spawn(move || f(value));
}

impl<T> Stage<T> {
  /// Also a parameter that the body does not name.
  async fn ignores_one(&self, matcher: CompletionMatcher, _reply: Message) { //~ matcher _reply
    matcher.complete().await;
  }
}
