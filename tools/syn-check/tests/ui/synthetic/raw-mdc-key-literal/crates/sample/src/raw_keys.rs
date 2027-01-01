const SOURCE: &str = "pekkoSource";
const THREAD: &str = "sourceThread";

fn fill(mdc: &mut Map) {
  mdc.put("pekkoTimestamp", 1);
  mdc.put(r"sourceActorSystem", 2);
  if mdc.has("pekkoAddress") {
    println!("{}", mdc.get("pekkoUid"));
  }
}

fn known(key: &str) -> bool {
  matches!(key, "pekkoSource" | "other")
}
