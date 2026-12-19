# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Routing Pool supervision, Resizer, startup handoff, selection reentry, mailbox selection, and Listeners order
  These reverse-draft acceptance examples come from the invariants, transitions, and witnesses of 6 routing Quint specifications (pool_routee_supervision, resizable_pool, routed_startup, router_select_reentry, router_mailbox_selection, listeners_order).
  Runs in which a broken version violates an invariant are negative controls. They link to EARS through negative_control_runs in links.yaml and have no scenarios.

  @SCN-ROU-001 @EARS-ROU-001 @EARS-ROU-002 @status:reverse-draft
  Scenario: A Pool with default supervision escalates failures of both initial and added routees to the parent and restarts all routees
    Given a Pool with the default supervision strategy and 3 initial routees is running
    When an initial routee fails
    Then the failure is escalated to the parent and all 3 routees restart
    When 1 routee is added with AdjustPoolSize and then the added routee fails
    Then the failure is escalated to the parent and all 4 routees restart

  @SCN-ROU-002 @EARS-ROU-003 @EARS-ROU-004 @EARS-ROU-005 @status:reverse-draft
  Scenario: A Pool with a Resizer reaches the lower bound via initial resize, resizes periodically using only normal messages, and does not count management messages
    Given a Pool has started with a Resizer that has a lower bound of 2, an upper bound of 4, and a resize interval of 2 messages
    Then the routee count is 2 after the initial resize
    When 2 normal messages are sent and the head processes Resize
    Then the routee count increases to 3 and the resize-in-progress flag is cleared
    When a management message is sent and then 1 normal message is sent
    Then the management message is not included in the counter and resizing is not triggered
    When 1 more normal message is sent and the head processes Resize
    Then the routee count increases to 4

  @SCN-ROU-003 @EARS-ROU-006 @status:reverse-draft
  Scenario: AdjustPoolSize to a Pool with a Resizer is clamped to the range between the upper and lower bounds
    Given a Pool with a Resizer with lower bound 2 and upper bound 4 is running with a routee count of 2
    When an AdjustPoolSize message requests an increase beyond the upper bound
    Then the routee count is clamped to the upper bound of 4
    When an AdjustPoolSize message requests a decrease below the lower bound
    Then the routee count is clamped to the lower bound of 2

  @SCN-ROU-004 @EARS-ROU-007 @status:reverse-draft
  Scenario: Even when all routees stop, a Pool with a Resizer does not stop its head automatically and recovers on the next resize
    Given a Pool with a Resizer with lower bound 2 and upper bound 4 is running
    When all routees stop
    Then the Pool head stays alive
    When 2 normal messages are sent and the head processes Resize
    Then the Pool creates routees again until the count reaches the lower bound of 2

  @SCN-ROU-005 @EARS-ROU-008 @EARS-ROU-009 @status:reverse-draft
  Scenario: The router switches to routed delivery only after draining the startup queue and preserves send order
    Given the router reference is still starting and routed delivery is not yet enabled
    When message 1 is sent before startup completes and message 2 and delayed send 3 are sent after the head drains the startup queue and switches to routed delivery
    Then the startup queue is empty and messages 1, 2, and 3 are delivered in this order

  @SCN-ROU-006 @EARS-ROU-010 @status:reverse-draft
  Scenario: Even when selection logic sends reentrantly to the same router, no lock is held and both messages are delivered
    Given a custom router that sends 1 more message to the same router during selection is running
    When 1 message is sent to the router
    Then the selection logic runs without holding the lock and the router delivers the 2 messages from the inner and outer sends

  @SCN-ROU-007 @EARS-ROU-011 @status:reverse-draft
  Scenario: Clearing the routee list releases each routee without holding the lock
    Given 2 user routees are registered with the router
    When the routee list is cleared
    Then the router releases the 2 routees without holding the lock

  @SCN-ROU-008 @EARS-ROU-012 @EARS-ROU-013 @status:reverse-draft
  Scenario: Pool and Group mailbox selection and routee refusal at creation and growth work as specified
    Given combinations of head and routee dispatcher requirements and mailbox configurations are provided
    When a Pool or Group is created for each configuration and dynamic growth is performed as needed
    Then conforming configurations select the expected mailbox capacity, stash capacity, and delivery order
    And a routee that does not conform to the requirements or fails during creation causes the entire Pool to be refused, and a failure during dynamic growth fails the head

  @SCN-ROU-009 @EARS-ROU-014 @status:reverse-draft
  Scenario: Listeners walks subscribers in ascending ActorRef order without duplicates regardless of registration order and removes them with Deafen
    Given the Listeners broadcaster's subscription set is empty
    When the broadcaster receives Listen for ranks 3, 0, 4, 1, 0 in that order, then Deafen for rank 3 and Listen for rank 2
    Then duplicate registration is suppressed and subscribers are always walked in ascending order 0, 1, 2, 4

  @SCN-ROU-010 @EARS-ROU-015 @EARS-ROU-016 @status:reverse-draft
  Scenario: In a Pool with a custom supervision strategy, Restart restarts only the failed routee, Stop removes it, and the router stops when all routees are gone
    Given a Pool with a custom supervision strategy and 3 initial routees is running
    When a routee fails in a Pool with the Restart strategy
    Then only the 1 failed routee restarts and the failure is not escalated to the parent
    When routees fail one after another in a Pool with the Stop strategy until 0 remain
    Then failed routees are removed and the router itself stops when all routees have been lost

  @SCN-ROU-011 @EARS-ROU-017 @EARS-ROU-018 @EARS-ROU-019 @status:reverse-draft
  Scenario: A Pool with a Resizer holds messages while starting, aborts creation on refusal of the initial resize, and retains the in-progress flag when Resize is refused because the mailbox is full
    Given a startup and runtime environment for a Pool with a Resizer is provided
    When the initial resize is refused or the Resizer throws an exception at startup
    Then the head does not stay alive and Pool creation is aborted with the routee count remaining 0
    When the initial resize completes while messages that arrived during startup are held
    Then all normal messages, including the held messages, are delivered to routees
    When the Resize message is refused while the head's mailbox is full
    Then the resize-in-progress flag is not cleared and remains set

  @SCN-ROU-012 @EARS-ROU-020 @status:reverse-draft
  Scenario: Normal messages whose selection result is NoRoutee go to dead letters
    Given the router returns NoRoutee and can obtain dead letters from the sender's ActorRef
    When the sender sends a normal message
    Then dead letters receive 1 message and routees receive 0 messages

  @SCN-ROU-013 @EARS-ROU-021 @status:reverse-draft
  Scenario: Broadcast delivers the same message to all current routees
    Given a router with no routees exists
    When Broadcast is sent to the router
    Then nothing is delivered to routees or to dead letters
    When 2 routees are added and Broadcast is sent again
    Then the 2 routees each receive the enclosed message and dead letters receive 0 messages

  @SCN-ROU-014 @EARS-ROU-022 @status:reverse-draft
  Scenario: After removing 1 routee, the router releases its reference outside the lock and delivers to the remaining routee
    Given 2 routees are registered with the router
    When one of the routees is removed
    Then 1 routee remains with the router and the removed reference is released outside the lock
    When Broadcast is sent to the router
    Then only the 1 remaining routee receives the enclosed message

  @SCN-ROU-015 @EARS-ROU-023 @status:reverse-draft
  Scenario: A Deploy supplied in code overrides the router, dispatcher, mailbox, path, scope, and config in Props according to the rules for each kind
    Given the router in Props is either a Pool or FromConfig and has a strategy and a resizer
    When the router in the supplied Deploy is a Pool with neither a strategy nor a resizer
    Then the router in Props is the supplied Pool with the strategy and resizer from the original Props
    When the supplied Deploy specifies FromConfig, a Group, or a user-defined router
    Then the supplied router replaces the router in Props
    When a Deploy with a dispatcher is followed by a Deploy with only a mailbox and then an empty Deploy
    Then dispatcher and mailbox each retain the value from the last Deploy that supplied it

  @SCN-ROU-016 @EARS-ROU-024 @status:reverse-draft
  Scenario: At creation time the deployment section's router takes precedence over the router supplied by a Deploy in code
    Given Props exist with a RoundRobinPool(12) Deploy layered onto FromConfig
    When an actor is created at a path without a section
    Then a RoundRobinPool with 12 routees is created
    When an actor is created at a path that has a RandomPool(4) section
    Then the section's RandomPool(4) is created

  @SCN-ROU-017 @EARS-ROU-025 @status:reverse-draft
  Scenario: An explicit resizer section enables the resizer for router creation and leaves the stored section unchanged
    Given a deployment section specifies only lower-bound under resizer
    When the Deployer reads that section
    Then a section with resizer.enabled set to on is passed to both the Pool and the user router's factory, and the stored section keeps resizer.enabled at the default off
    When the Deployer reads a section that specifies both resizer and optimal-size-exploring-resizer with enabled set to on for the latter
    Then creation is refused

  @SCN-ROU-018 @EARS-ROU-026 @status:reverse-draft
  Scenario: A directly supplied strategy reports the first routee's Kill to the parent
    Given a Round Robin Pool with a directly configured strategy that sends ActorKilledException to the test actor and returns Escalate exists
    When GetRoutees is sent
    Then 1 routee is returned
    When Kill is sent to the first routee
    Then the test actor receives exactly 1 ActorKilledException for that routee from the strategy
    And the head's parent records 1 ActorKilledException whose source is the head

  @SCN-ROU-019 @EARS-ROU-027 @status:reverse-draft
  Scenario: A strategy passed to FromConfig reports the first routee's Kill to the parent
    Given a strategy that sends ActorKilledException to the test actor and returns Escalate is specified in FromConfig and /router1 is configured as a Round Robin Pool
    When GetRoutees is sent
    Then 3 routees are returned
    When Kill is sent to the first routee
    Then the test actor receives exactly 1 ActorKilledException for that routee from the strategy
    And the head's parent records 1 ActorKilledException whose source is the head

  @SCN-ROU-020 @EARS-ROU-028 @status:reverse-draft
  Scenario: A Broadcast ask to a ScatterGather group that includes a stopped routee returns the surviving routee's response
    Given a ScatterGatherFirstCompleted group with routee 1 and routee 14 is running
    When a Broadcast is sent via ask after routee 1 is stopped with a Broadcast
    Then routee 1 is stopped and the surviving routee 14 returns response 14

  @SCN-ROU-021 @EARS-ROU-029 @status:reverse-draft
  Scenario: Messages sent to a NoRouter connection reach the routee actor in send order
    Given an actor created with NoRouter.props exists
    When hello and end are sent in this order
    Then hello and end reach the routee actor in this order
