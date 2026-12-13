// #1810: aab6865a02f843981c051c18c12d0009ab303fd4
// crates/fraktor-actor-kernel/src/kernel/event/event_stream_bus.rs:177
fn publish_through(recipients: Vec<ActorRef>, message: Message) {
  for recipient in recipients {
    recipient.tell(message.clone(), recipient.clone());
  }
}

// #1844: 115fd32e042da24112c5b80358d54c682a464cfa
// crates/fraktor-actor-kernel/src/kernel/event/event_stream.rs:425
fn start_default_loggers(&self, loggers: &[ActorRef]) {
  for logger in loggers {
    logger.tell(InitializeLogger::new(self.bus.clone()), logger.clone());
  }
}

// #1927: e0d2a6d053e223b0210a50fc91178ba3bb023c8a
// crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs:7058
fn flush_deferred_replies(cell: &mut ActorCell) {
  let ready = cell.take_deferred_replies();
  for DeferredReply { reply_to, message } in ready {
    let sender = reply_to.clone();
    reply_to.send_message(message, sender);
  }
}

fn by_reference(target: &ActorRef) {
  target.tell("ping", target);
}

// A name a `for`, an arm, an `if let` or a closure binds shadows the alias
// only inside its own body; after it, the alias is back (PR #2312 review).
fn shadowed_inside_only(target: ActorRef, others: Vec<ActorRef>, maybe: Option<ActorRef>) {
  let sender = target.clone();
  for sender in others {
    drop(sender);
  }
  match maybe.clone() {
    | Some(sender) => drop(sender),
    | None => {},
  }
  if let Some(sender) = maybe {
    drop(sender);
  }
  let consume = |sender: ActorRef| drop(sender);
  consume(target.clone());
  target.tell("after the shadows", sender);
}

// A `let` name is not in scope in its own initializer.
fn rebound_to_itself(target: ActorRef) {
  let sender = target.clone();
  let sender = sender;
  target.tell("rebound to itself", sender);
}

// Parameters of one function do not leak into the next.
fn takes_sender(sender: ActorRef) {
  drop(sender);
}

fn after_another_function(target: ActorRef) {
  let sender = target.clone();
  target.tell("after another function", sender);
}

// A type annotation does not hide the alias (PR #2312 review).
fn annotated(target: ActorRef) {
  let sender: ActorRef = target.clone();
  target.tell("annotated", sender);
}

// An assignment points the name at the new reference.
fn assigned(target: ActorRef, other: ActorRef) {
  let mut sender = other.clone();
  sender = target.clone();
  target.tell("assigned", sender);
}

// `let sender = sender.clone();` keeps the old binding's reference.
fn cloned_from_itself(target: ActorRef) {
  let sender = target.clone();
  let sender = sender.clone();
  target.tell("cloned from itself", sender);
}

// The scrutinee of `if let` and `while let` reads the outer alias (PR #2312 review).
fn scrutinee_reads_the_outer_alias(target: ActorRef, maybe: Option<ActorRef>) {
  let sender = target.clone();
  if let Some(sender) = {
    target.tell("in the if let scrutinee", sender.clone());
    maybe.clone()
  } {
    drop(sender);
  }
  while let Some(sender) = {
    target.tell("in the while let scrutinee", sender.clone());
    None::<ActorRef>
  } {
    drop(sender);
  }
}

// A closure that is never called does not change the alias (PR #2312 review).
fn closure_assignment(target: ActorRef, other: ActorRef) {
  let mut sender = target.clone();
  let change = || {
    sender = other.clone();
  };
  drop(change);
  target.tell("after the closure", sender);
}

// Both branches assign the recipient, so the alias holds after the `if`.
fn both_branches(target: ActorRef, other: ActorRef, flag: bool) {
  let mut sender = other.clone();
  if flag {
    sender = target.clone();
  } else {
    sender = target.clone();
  }
  target.tell("after both branches", sender);
}

// Two names that are the same reference on every path stay so after the join
// (PR #2312 review).
fn same_on_every_path(first: ActorRef, second: ActorRef, flag: bool) {
  let mut recipient = first.clone();
  let mut sender = recipient.clone();
  if flag {
    recipient = second.clone();
    sender = recipient.clone();
  }
  recipient.tell("same on every path", sender);
}

// A `while` condition runs at least once.
fn while_condition(target: ActorRef, other: ActorRef) {
  let mut sender = other.clone();
  while {
    sender = target.clone();
    false
  } {}
  target.tell("after the while condition", sender);
}

// A send in a `while` condition is reported once, though the condition is read twice.
fn send_in_while_condition(target: ActorRef) {
  while {
    target.tell("in the condition", target.clone());
    false
  } {}
}
