package lease

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/k3s-io/kine/pkg/server"
)

// recordPrefix is where the records of the leases are stored: a lease
// exists while its record does.
const recordPrefix = "/kine/leases/"

// recordEnd is the first key after the records of the leases.
const recordEnd = "/kine/leases0"

// recordID returns the number of the lease the key is the record of; a key
// of something else is not ok.
func recordID(key string) (id int64, ok bool) {
	number, found := strings.CutPrefix(key, recordPrefix)
	if !found {
		return 0, false
	}
	id, err := strconv.ParseInt(number, 10, 64)
	// a number written another way, +1 or 01, is not the key of a lease
	if err != nil || server.IsLegacyLease(id) || recordKey(id) != key {
		return 0, false
	}
	return id, true
}

// recordKey returns the key of the record of the lease.
func recordKey(id int64) string {
	return recordPrefix + strconv.FormatInt(id, 10)
}

// recordValue returns the value of the record of a lease with the time to
// live, in seconds.
func recordValue(ttl int64) []byte {
	return []byte(strconv.FormatInt(ttl, 10))
}

// recordTTL returns the time to live, in seconds, of the lease of the record.
func recordTTL(record *server.KeyValue) (int64, error) {
	ttl, err := strconv.ParseInt(string(record.Value), 10, 64)
	if err != nil || ttl < 1 || ttl > maxTTL {
		return 0, fmt.Errorf("lease record %s does not hold a time to live: %q", record.Key, record.Value)
	}
	return ttl, nil
}
