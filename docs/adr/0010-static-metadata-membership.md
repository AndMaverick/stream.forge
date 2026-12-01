# ADR 0010: The metadata group membership is the static broker list

Status: accepted, with a known limitation.

## Decision

The brokers named in `-peers` are the members of the metadata Raft group. Raft
membership change exists at the consensus layer and is used for partition
reassignment, but no operator command or protocol request changes the metadata
group, so brokers cannot be added or removed from a running cluster.

## Consequences

- Cluster size is fixed at deployment. Growing a cluster means building a new one
  and moving data with an application-level copy. Recorded in LIMITATIONS.md.
- Replicas of a partition can be moved among the existing brokers with
  `sfctl reassign`.
