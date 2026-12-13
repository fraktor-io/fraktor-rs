fn sends_to_itself(sink: ActorRef) {
  sink.tell("hello", sink.clone());
}
