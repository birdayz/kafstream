# A static member that restarts in a cooperative handoff strands partitions

| | |
|---|---|
| Upstream ticket | not filed yet, maybe later (searched the KAFKA project on 2026-12-31) |
| Affected | Apache Kafka 4.4.0 and trunk at `2882ab66f0`, classic group protocol |
| Needs | `group.instance.id` and a cooperative assignor |
| Upstream fix | kept here as a patch, not submitted yet |
| Our client | works around it, see K-27 in [11 Kafka client](../spec/11-kafka-client.md) |

## What happens

With the cooperative protocol a partition moves in two rebalances. Its owner gets an assignment
without it, revokes it, and joins again. Only the second rebalance assigns it to the new owner.

If the owner is a static member and restarts after revoking but before it joins again:

1. The new process knows nothing about the join that was still due.
2. It joins with the same `group.instance.id`. The group is `Stable` and the selected protocol has
   not changed, so the coordinator answers from the current generation without a rebalance. For the
   leader that is `skipAssignment=true`.
3. The other members have nothing to revoke and do not join.

The group is `Stable`, every member heartbeats successfully, and the revoked partition is assigned
to nobody until something unrelated causes a rebalance. This applies to the leader and to followers.
The same happens when the static member is interrupted without a restart, for example when its
`max.poll.interval.ms` expires and it joins again without a member ID.

The code is `GroupMetadataManager.updateStaticMemberThenRebalanceOrCompleteJoin`: for a `Stable`
group it only compares the selected protocol name.

## Related tickets

Both have the same symptom and a different trigger, and neither covers this one.

- [KAFKA-21647](https://issues.apache.org/jira/browse/KAFKA-21647): upgrading to the consumer
  protocol by static member replacement. Fixed in 4.3.3, 4.4.1 and 4.5.0.
- [KAFKA-21817](https://issues.apache.org/jira/browse/KAFKA-21817): downgrading by static member
  replacement. Open.

## Reproducer and proposed fix

[static-cooperative-restart.patch](static-cooperative-restart.patch) applies to Apache Kafka trunk at
`2882ab66f0`. It has the Apache License 2.0, like the files that it changes.

```sh
git apply static-cooperative-restart.patch
./gradlew :clients:clients-integration-tests:test \
  --tests org.apache.kafka.clients.consumer.StaticMemberCooperativeRestartTest
```

`StaticMemberCooperativeRestartTest` uses real consumers and an embedded broker. A listener that
throws from `onPartitionsRevoked` stops the member before its follow-up join, without depending on
timing.

| Test | Without the fix | With the fix |
|---|---|---|
| `testLeaderRestartsBeforeTheFollowUpRebalance` | fails, one partition unowned | passes |
| `testFollowerRestartsBeforeTheFollowUpRebalance` | fails, one partition unowned | passes |
| `testRestartAfterTheHandoffDoesNotRebalance` (control) | passes | passes |

With the fix `GroupMetadataManagerTest` passes, and so do checkstyle and spotless.

**The fix.** Before it replaces the member, the coordinator checks whether the old member claimed
(`ownedPartitions`) a partition that its current assignment does not contain. That is the condition
on which the Java consumer joins again. If so, it prepares a rebalance in place of answering from the
stable group. Both values are in the persisted group metadata, so this also holds after a
coordinator failover. A restart at any other time still does not cause a rebalance.

**Limits.** It covers this handoff only. A group that lacks a partition for another reason, such as
a leader that restarts while a topic has no metadata, stays as it is. The patch has no unit test in
`GroupMetadataManagerTest` yet. Redpanda has not been checked.

## Our workaround

Brokers without the fix will be around for long, so our client looks for itself. A static member
that has joined without a member ID asks `DescribeGroups` after its first sync. A partition of its
topics that no member has and no member claims has nobody who will ask for it, and the member joins
again. A claimed partition is still on its way. This needs no broker change, also finds partitions
that went missing for other reasons, and still works if the member restarts twice.

It does not help a group in which only Java members restart.

## Ticket text

Filing it needs an ASF Jira account, which can be requested at
<https://selfserve.apache.org/jira-account.html>.

**Summary:** Static member restart between cooperative rebalances leaves partitions unassigned in a
Stable classic group

**Description:**

With the classic protocol and a cooperative assignor, a partition moves in two generations: the owner
revokes it in the first and rejoins, and the second assigns it. If the owner is a static member and
restarts before that rejoin, `updateStaticMemberThenRebalanceOrCompleteJoin` answers it from the
Stable group, because the selected protocol is unchanged (`skipAssignment=true` for the leader). The
restarted process does not know that a rejoin is due, and the other members have nothing to revoke.
The group stays Stable with the revoked partition in no member's assignment.

Steps: two static consumers A and B with `cooperative-sticky`, a topic with 2 partitions. A owns
both. Start B. When A is told to revoke one partition, stop A before it sends JoinGroup again, and
start a new consumer with A's `group.instance.id`.

Expected: each owns one partition. Observed: A owns one, B none, the other partition has no owner.

An integration test that shows this for the leader and for a follower, and a fix in the group
coordinator, can be attached.
