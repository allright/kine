package lease

import "strconv"

// recordPrefix is where the records of the leases are stored: a lease
// exists while its record does.
const recordPrefix = "/kine/leases/"

// recordKey returns the key of the record of the lease.
func recordKey(id int64) string {
	return recordPrefix + strconv.FormatInt(id, 10)
}

// recordValue returns the value of the record of a lease with the time to
// live, in seconds.
func recordValue(ttl int64) []byte {
	return []byte(strconv.FormatInt(ttl, 10))
}
