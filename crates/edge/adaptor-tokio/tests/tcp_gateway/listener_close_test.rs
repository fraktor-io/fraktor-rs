// SPDX-License-Identifier: Apache-2.0

//! End of the listeners of a gateway and a hub, while the runtime has no worker left to drop their tasks.

use crate::listener_scene::{ListenerOwner, ListenerScene};

async fn the_addresses_are_free_once_the_owner_has_terminated(kind: ListenerOwner) {
  let mut scene = ListenerScene::start(kind).await;
  assert_eq!(scene.free_addresses(), 0, "{kind:?}: the actor listens");
  scene.hold_workers().await;
  scene.stop_owner().await;
  assert_eq!(scene.free_addresses(), kind.listeners(), "{kind:?}: every address is free");
  scene.shutdown().await;
}

#[tokio::test]
async fn a_gateway_frees_its_address_before_its_watcher_hears_of_its_end() {
  the_addresses_are_free_once_the_owner_has_terminated(ListenerOwner::Gateway).await;
}

#[tokio::test]
async fn a_hub_frees_every_address_before_its_watcher_hears_of_its_end() {
  the_addresses_are_free_once_the_owner_has_terminated(ListenerOwner::Hub).await;
}

/// The device of each address connects while no worker can drop the task of the earlier instance.
async fn a_restart_keeps_the_listeners(kind: ListenerOwner) {
  let mut scene = ListenerScene::start(kind).await;
  for door in 0..kind.listeners() {
    scene.hold_workers().await;
    scene.restart_owner().await;
    assert_eq!(scene.free_addresses(), 0, "{kind:?}: the restarted actor listens");
    scene.greet(door).await;
    assert_eq!((scene.served(), scene.turned_away()), (door, 0), "{kind:?}: the device waits");
    scene.release_workers().await;
    assert_eq!((scene.served(), scene.turned_away()), (door + 1, 0), "{kind:?}: the device is served");
  }
  scene.stop_owner().await;
  assert_eq!(scene.free_addresses(), kind.listeners(), "{kind:?}: a restarted actor still closes its listeners");
  scene.shutdown().await;
}

#[tokio::test]
async fn a_restarted_gateway_keeps_its_listener() {
  a_restart_keeps_the_listeners(ListenerOwner::Gateway).await;
}

#[tokio::test]
async fn a_restarted_hub_keeps_every_listener() {
  a_restart_keeps_the_listeners(ListenerOwner::Hub).await;
}

/// The next actor listens on the addresses of the last one, whose tasks still wait for a worker.
#[tokio::test]
async fn a_hub_starts_again_on_the_addresses_of_the_last_one() {
  let mut scene = ListenerScene::start(ListenerOwner::Hub).await;
  scene.hold_workers().await;
  scene.greet(0).await;
  scene.stop_owner().await;
  scene.hear_answers().await;
  assert_eq!((scene.served(), scene.turned_away()), (0, 1), "nobody accepts the device that waited");
  scene.start_again().await;
  scene.greet(1).await;
  scene.release_workers().await;
  assert_eq!((scene.served(), scene.turned_away()), (1, 1), "the next hub serves the device");
  scene.shutdown().await;
}
