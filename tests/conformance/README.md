# Conformance tests

One set of tests, run against a real etcd and against kine.
A test that is green on etcd and red on kine shows a difference of kine; a test that is red on etcd is a wrong test.

## Running

```bash
KINE_CONFORMANCE_TARGET=etcd        go test -race ./tests/conformance/...
KINE_CONFORMANCE_TARGET=kine-sqlite go test -race ./tests/conformance/...

docker run -d --name kine-conformance-pg -e POSTGRES_PASSWORD=pw -p 127.0.0.1::5432 postgres:17-alpine
docker port kine-conformance-pg 5432
KINE_CONFORMANCE_TARGET=kine-postgres \
KINE_CONFORMANCE_DSN='postgres://postgres:pw@127.0.0.1:<port>/postgres?sslmode=disable' \
    go test -count=1 -race ./tests/conformance/...
```

- Without `KINE_CONFORMANCE_TARGET` the tests run against kine on sqlite.
- etcd is the embedded server of the version in `go.mod`; kine is started in the test process.
- `-count=1` on PostgreSQL: the server is not a part of what `go test` caches a result by.
- Every test gets its own server; on PostgreSQL every test gets its own database, so point `KINE_CONFORMANCE_DSN` at a throw-away server.
- Add `-v` to see the known differences: they are reported as skipped tests with the reason.
- The tests of two kine on one database (`twokine_test.go`) run on the `kine-postgres` target only and are skipped on the others.

## Known differences from etcd

A test in this table is still run on kine. It has to fail there with the listed failure: when it passes, or fails another way, the run is red until its entry in `knownDifferences` (`target_test.go`) and the row here are updated; the two are checked against each other.

| Test | etcd | kine |
|------|------|------|
| `TestKeyVersionCountsWrites` | the version of a key counts its writes since creation: 1, 2, 3 | kine does not keep the version, it is always 0 |
| `TestK8sEventExpires` | a key under a lease that nobody renews is deleted when the lease ends | kine keeps the lease and does not yet delete its keys: the key stays |
| `TestK8sLeaseSharedByKeys` | two keys written a second apart under one lease are deleted together, in one revision, when the lease ends | kine keeps the lease and does not yet delete its keys: both keys stay |
| `TestK8sMasterLeaseRewrite` | a key rewritten under a new lease every 2 seconds stays, and is deleted when the last lease ends | kine keeps the lease and does not yet delete its keys: the key stays after the last lease |

## Checked on kine only

A test in this table is skipped on etcd: what it checks is a decision of kine, and etcd does it another way.

| Test | etcd | kine |
|------|------|------|
| `TestLegacyLeaseKeyExpiresOnKine` | a key cannot be written under a lease that was not granted | a lease number below 2^30 that was not granted is the time to live of the key, in seconds, as it was before kine kept leases |
| `TestGrantWithIDRejectedOnKine` | a grant may ask for a lease number of its own | kine chooses the number: such a grant is refused with `InvalidArgument` |

## Refusals and differences without a conformance test

What kine refuses on purpose or answers in its own way. The tests of kine itself (`pkg/server`) pin the entries marked with a test; the others are only written down here.

| Request | etcd | kine | Test |
|---------|------|------|------|
| `DeleteRange` with `RangeEnd` | deletes the range | `Unimplemented`; one key at a time only | `TestDeleteRangeOfKeysRefused` |
| `DeleteRange` of a key that is written during each of 10 attempts | deletes the key | `Unavailable` | `TestDeleteRangeEndlessContention` |
| `Range` sorted or filtered by create revision over more than 10000 keys | returns the keys | `ResourceExhausted` | `TestListSortedRefusesHugeRange` |
| `Range` sorted or filtered by create revision over all keys at an earlier revision | returns the keys | `Unimplemented` | `TestListSortedRefusesAllKeysAtRevision` |
| `Range` over all keys at an earlier revision, not sorted | returns the keys | no keys and count 0 on the SQL backends | |
| `Range` over all keys | only the keys of clients | on the SQL backends also the row kine keeps its compact revision in; it is a part of the count | |
| `Range` over all keys with a limit | at most `limit` keys | the SQL backends ignore the limit: all keys but the last one; the key expiry relies on it for its first page | |
| `LeaseGrant` with a time to live of 0 or below | raises it to the shortest time to live of the server | refused like one that is too long, with `ErrLeaseTTLTooLarge` | `TestGrantRejectsBadTTL` |
| `LeaseGrant` with 10000 live leases | grants | `ResourceExhausted`; a kine counts the leases it has seen, one granted through another kine a moment ago is not in the count yet | `TestGrantRefusedAboveLimit` |
| The end of a lease that is not kept alive | the leader ends it some time after its time to live | the kine that granted it ends it at its time to live; when that kine is gone, another one does a tenth of the time to live, at least 2 seconds, and up to a second later; a kine counts the time from the renewal it has seen, one that has just started from its start | `TestForeignLeaseWaitsGrace` |
| A lease record under `/kine/leases/` that holds no time to live | there are no such records | the lease is never ended; kine logs it once for every write of the record | `TestBrokenRecordIsLoggedOnce` |
| `Range` sorted by key, version, mod revision or value | sorts | `Unimplemented` | `TestRangeUnsupportedSortStillRejected` |
| `Range` with `MinCreateRevision`, `MinModRevision`, `MaxModRevision` or `Serializable` | filters, or reads without consensus | `Unimplemented` | `TestRangeUnsupportedSortStillRejected` |
| `Range` with the sort target create revision, no sort order and a limit | sorts only the first limit + 1 keys by name | sorts the whole range | |
| `Alarm` with `ACTIVATE` | raises the alarm | refused; there are no alarms | `TestAlarmActivateRejected` |
| `MemberUpdate`, `MemberList` | members have numbers of their own, peer addresses are stored | one member with the number 0; peer addresses are kept in memory until a restart, by each kine for itself | `TestMemberUpdateIsReturnedByMemberList` |
| `MemberUpdate` with peer addresses that are not URLs, or none | the server takes them, its client checks them | `InvalidArgument` | `TestMemberUpdateBadPeerURLs` |
