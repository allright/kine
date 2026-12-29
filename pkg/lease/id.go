package lease

import (
	"math/rand/v2"

	"github.com/k3s-io/kine/pkg/server"
)

// idCount is how many lease numbers there are: they go from
// server.FirstLeaseID up to the largest value of the 32 bit lease column of
// the SQL drivers.
const idCount = 1 << 30

// randomID returns a lease number picked at random. Nothing but the storage
// tells whether it is free.
func randomID() int64 {
	return server.FirstLeaseID + rand.Int64N(idCount)
}
