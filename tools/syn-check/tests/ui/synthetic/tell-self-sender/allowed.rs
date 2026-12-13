// The fixes of #1810 and #1844 send with noSender.
fn publish_through(recipients: Vec<ActorRef>, message: Message) {
  for recipient in recipients {
    recipient.tell(message.clone(), recipient.no_sender());
  }
}

// The fix of #1927 names the stopped actor as the sender.
fn flush_deferred_replies(cell: &mut ActorCell) {
  let sender = cell.self_ref();
  for DeferredReply { reply_to, message } in cell.take_deferred_replies() {
    reply_to.send_message(message, sender.clone());
  }
}

// Dead letters sending to itself is noSender (AskSupport.scala:617,628).
impl ScatterGatherReply {
  fn post(&self, message: Message, sender: ActorRef, recipient: ActorRef) {
    self.dead_letters.tell(DeadLetter::from_message(message, sender, recipient), self.dead_letters.clone());
  }

  fn late_reply(&self, payload: Payload) {
    let no_sender = self.classic.dead_letters();
    let no_sender_reply = no_sender.clone();
    no_sender_reply.tell(CarriedMessage::new(payload), no_sender_reply.clone());
  }
}

// A local bound in a block that has closed is no longer an alias.
fn closed_scope(target: ActorRef, other: ActorRef) {
  {
    let sender = target.clone();
    other.tell("in scope", sender);
  }
  let sender = other;
  target.tell("out of scope", sender);
}

// Other methods and other arities are not sends.
fn other_calls(target: ActorRef) {
  target.compare(target.clone());
  target.tell_all("x", target.clone());
}

// Two locals bound to two calls are two actors.
fn two_spawns(system: &ActorSystem, props: &Props) {
  let first = system.spawn(props);
  let second = system.spawn(props);
  first.tell("hello", second);
}

// A name bound again by a `for` pattern or a closure parameter is not the alias.
fn rebound(target: ActorRef, others: Vec<ActorRef>) {
  let sender = target.clone();
  for sender in others {
    target.tell("from each", sender);
  }
  let send = |sender: ActorRef| target.tell("from the parameter", sender);
  send(target.clone());
}

// An alias keeps the binding it was made from when the name is bound again
// (PR #2312 review).
fn shadowed_recipient() {
  let recipient = make_ref();
  let sender = recipient.clone();
  let recipient = make_ref();
  recipient.tell("to the new one", sender);
}

// An assignment of another reference ends the alias.
fn reassigned(target: ActorRef, other: ActorRef) {
  let mut sender = target.clone();
  sender = other;
  target.tell("reassigned", sender);
}

// A field of a call is a new reference each time.
fn fields_of_calls() {
  let first = spawn_holder().actor;
  let second = spawn_holder().actor;
  first.tell("hello", second);
}

// The then-branch's assignment does not reach the else-branch (PR #2312 review).
fn else_branch(target: ActorRef, other: ActorRef, flag: bool) {
  let mut sender = other.clone();
  if flag {
    sender = target.clone();
  } else {
    target.tell("from other", sender.clone());
  }
}

// One branch assigns the recipient, so after the `if` it is not known.
fn one_branch(target: ActorRef, other: ActorRef, flag: bool) {
  let mut sender = other.clone();
  if flag {
    sender = target.clone();
  }
  target.tell("maybe from other", sender);
}

// Dead letters reached through a call is still noSender.
fn dead_letters_of_a_call(context: &ActorContext, message: Message) {
  let no_sender = context.system().dead_letters();
  no_sender.tell(message, no_sender.clone());
}

// Dead letters on every path is still noSender after the join (PR #2312 review).
fn dead_letters_on_every_path(system_a: &ActorSystem, system_b: &ActorSystem, flag: bool) {
  let mut no_sender = system_a.dead_letters();
  if flag {
    no_sender = system_b.dead_letters();
  }
  no_sender.tell("ok", no_sender.clone());
}

// What the condition assigns reaches the else-branch too.
fn condition_assignment(target: ActorRef, other: ActorRef, flag: bool) {
  let mut sender = target.clone();
  if {
    sender = other.clone();
    flag
  } {
  } else {
    target.tell("from other", sender.clone());
  }
}

// The right side of `&&` may not run, so the else-branch may see `other`
// (PR #2312 review).
fn short_circuit(target: ActorRef, other: ActorRef, flag: bool) {
  let mut sender = other.clone();
  if flag && {
    sender = target.clone();
    true
  } {
  } else {
    target.tell("maybe from other", sender.clone());
  }
}

// The condition runs again after the body before the loop ends.
fn while_condition_again(target: ActorRef, other: ActorRef) {
  let mut sender = other.clone();
  let mut source = target.clone();
  let mut again = true;
  while {
    sender = source.clone();
    again
  } {
    source = other.clone();
    again = false;
  }
  target.tell("from the last condition", sender);
}
