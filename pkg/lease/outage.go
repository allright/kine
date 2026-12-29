package lease

import (
	"context"
	"time"

	"github.com/sirupsen/logrus"
)

// keyFailuresInRow is after how many failed deletes of keys in a row the
// lessor leaves the rest of them for later: one failure may be of one key,
// two in a row are of the storage.
const keyFailuresInRow = 2

// storageFailed takes note of a request the storage has failed, and says so
// in the log once for the whole time the storage is down. A request given
// up because its caller has stopped is no failure of the storage.
func (l *Lessor) storageFailed(ctx context.Context, err error) {
	if ctx.Err() != nil {
		return
	}
	l.mu.Lock()
	reported := !l.downSince.IsZero()
	if !reported {
		l.downSince = time.Now()
	}
	l.mu.Unlock()
	if !reported {
		logrus.Warnf("The storage has failed a request of the lessor: leases are not ended and their keys are not deleted until it answers, it is asked again every %s: %v", retryInterval, err)
	}
}

// storageAnswered takes note of a request the storage has answered, and
// says so in the log when it was down before.
func (l *Lessor) storageAnswered() {
	l.mu.Lock()
	since := l.downSince
	l.downSince = time.Time{}
	l.mu.Unlock()
	if !since.IsZero() {
		logrus.Infof("The storage answers the lessor again after %s", time.Since(since))
	}
}
