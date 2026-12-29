Kine (Kine is not etcd)
=======================

Kine is an etcdshim that provides an etcd-compatible API on top of various backend datastores:
- SQL ([SQLite](/pkg/drivers/sqlite), [MySQL/MariaDB](/pkg/drivers/mysql), [Postgres](/pkg/drivers/pgsql))
- [Memory](/pkg/drivers/memory) (ephemeral btree)
- [NATS](/pkg/drivers/nats) (embedded or external JetStream)
- [T4](/pkg/drivers/t4) (standalone or with S3)

## Features
- Can be ran standalone so any k8s (not just K3s) can use Kine
- Implements the subset of the etcd V3 API required by the Kubernetes API server - not intendend to be usable as a generic etcd server
  - [Lease](https://pkg.go.dev/go.etcd.io/etcd/client/v3#Lease): Grant, KeepAlive, Revoke
  - [Watcher](https://pkg.go.dev/go.etcd.io/etcd/client/v3#Watcher): Watch, RequestProgress, Close
  - [KV](https://pkg.go.dev/go.etcd.io/etcd/client/v3#KV): Put, Get, GetStream, Delete, Compact, Txn
  - [Cluster](https://pkg.go.dev/go.etcd.io/etcd/client/v3#Cluster): MemberList, MemberUpdate
  - [Maintenance](https://pkg.go.dev/go.etcd.io/etcd/client/v3#Maintenance): Status, AlarmList, AlarmDisarm

See an [example](/examples/minimal.md).

## High Availability

If you want to run multiple Kine instances (or multiple K3s server nodes, using the Kine embedded in K3s) you must use an external SQL database, or NATS, or T4.
* The SQLite and Memory backends support only a single Kine instance.
* The SQLite backend does not support use of shared-cache mode without WAL journal.
* The SQLite backend does not support use of temporary or in-memory databases; use the Memory backend instead.
* The SQLite backend does not not support running multiple instances against a shared DB file; either on a single host, or on shared storage mounted by multiple hosts.

## Order of Events

Kine sends the events of the SQL backends strictly in the order of revisions. A revision whose row is not visible yet - its insert is still open in another session - holds back every event after it until the row, or the fill kine puts in its place, is visible.
* While such an insert is open, watches through this Kine instance wait. Nothing is lost or repeated when it commits.
* A watch with a start revision gets every event from that revision on, also the one of a row that commits late. A watch without one gets the events above the revision that is current when it opens.
* At start Kine reads the log from the compact revision to the current one, to close the gaps left there; watches with a start revision open when it is done. A client that opens its watches on one gRPC stream waits with all of them, as they are created one after another. One line of the log at the info level reports the revisions and the time.
    * The read costs more than its length: on PostgreSQL about a third of a second for 10 000 rows above the compact revision and several seconds for 50 000.
    * With `--compact-interval=0` Kine does not compact by itself; the log is then compacted only when a client asks for it, as the Kubernetes apiserver does every 5 minutes. With no client that does, the read at start is the whole log.
* A Kine instance does not compact above the revision it has itself reached, also when a client asks for more: such a request waits for Kine to reach the revision, and fails after `--compact-timeout`. Another instance on the same database may compact further.
* Kine stops when the highest revision of the database stays below a revision it has already sent, as after a restore of the database from an older copy. This is checked every 5 seconds, with or without compaction.
* On MySQL it has not been verified that the insert of a fill waits for the open insert of the same revision, as it does on PostgreSQL.

## Developer Documentation

A high level flow diagram and overview of code structure is available at [docs/flow.md](/docs/flow.md).
