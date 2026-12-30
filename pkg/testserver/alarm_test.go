package testserver

import (
	"testing"
)

// etcdctl endpoint health lists the alarms, and takes an error for an
// unhealthy endpoint.
func TestAlarmList(t *testing.T) {
	client := RunEtcd(t)
	resp, err := client.AlarmList(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Alarms) != 0 {
		t.Errorf("got alarms %v, want none", resp.Alarms)
	}
}
