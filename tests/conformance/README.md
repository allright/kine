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
