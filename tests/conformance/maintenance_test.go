package conformance

import (
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// The alarms of a healthy server are listed, and all of them are switched
// off: both answers are empty, without an error.
func TestAlarmListEmpty(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		listed, err := c.AlarmList(requestContext(t))
		if err != nil {
			t.Fatalf("listing alarms: %v", err)
		}
		if listed.Header == nil || len(listed.Alarms) != 0 {
			t.Errorf("listing alarms: header %v, alarms %v, want a header and no alarms", listed.Header, listed.Alarms)
		}

		disarmed, err := c.AlarmDisarm(requestContext(t), &clientv3.AlarmMember{})
		if err != nil {
			t.Fatalf("switching off all alarms: %v", err)
		}
		if len(disarmed.Alarms) != 0 {
			t.Errorf("switching off all alarms: %v, want none", disarmed.Alarms)
		}
	})
}
