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

## Known data races in kine

A test in this table (`knownDataRaces` in `target_test.go`) is skipped on kine under the race detector, where the race fails it whatever it checks. It runs on etcd, and on kine only without the detector, so a run against kine is complete only with this second command:

```bash
KINE_CONFORMANCE_TARGET=kine-sqlite go test -count=1 -run TestK8sMasterLeaseRewrite ./tests/conformance/...
```

The skip does not notice the fix of the race: remove the entry and the row together with the fix.

| Test | Race |
|------|------|
| `TestK8sMasterLeaseRewrite` | `pkg/ttl`: `save` moves the deadline of a key rewritten under a lease while `handle`, the expiry worker, reads it without the lock |
