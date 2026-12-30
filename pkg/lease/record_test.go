package lease

import "testing"

// Only the key the lessor writes itself is the record of a lease: a number
// written another way is the number of no lease a client can have, and the
// record under it would be one more lease for the lessor to end.
func TestRecordIDWantsCanonicalKey(t *testing.T) {
	tests := []struct {
		name   string
		key    string
		wantID int64
		wantOK bool
	}{
		{"the key of a lease", "/kine/leases/1073741824", 1073741824, true},
		{"a plus sign", "/kine/leases/+1073741824", 0, false},
		{"leading zeros", "/kine/leases/01073741824", 0, false},
		{"a number of the old kind", "/kine/leases/60", 0, false},
		{"not a number", "/kine/leases/abc", 0, false},
		{"a key below the record", "/kine/leases/1073741824/x", 0, false},
		{"another key", "/registry/leases/1073741824", 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id, ok := recordID(tt.key)
			if id != tt.wantID || ok != tt.wantOK {
				t.Errorf("recordID(%q) = %d, %v, want %d, %v", tt.key, id, ok, tt.wantID, tt.wantOK)
			}
		})
	}
}
