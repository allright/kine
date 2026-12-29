package server_test

import (
	"testing"

	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// There is nothing an alarm could be raised for: raising one is refused.
func TestAlarmActivateRejected(t *testing.T) {
	kv := server.New(nil, nil, "", 0, "")

	resp, err := kv.Alarm(t.Context(), &etcdserverpb.AlarmRequest{
		Action: etcdserverpb.AlarmRequest_ACTIVATE,
		Alarm:  etcdserverpb.AlarmType_NOSPACE,
	})
	if err == nil || err.Error() != "alarm is not supported" {
		t.Errorf("raising an alarm: response %v, error %v, want alarm is not supported", resp, err)
	}
}
