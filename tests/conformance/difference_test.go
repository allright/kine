package conformance

import (
	"os"
	"strings"
	"testing"
)

func TestObserveFailure(t *testing.T) {
	tests := []struct {
		name string
		body func(t testing.TB)
		want []string
	}{
		{
			name: "passing body reports nothing",
			body: func(t testing.TB) { t.Log("fine") },
			want: nil,
		},
		{
			name: "fatal stops the body",
			body: func(t testing.TB) {
				// through a variable: the linter knows that code after Fatalf is not reached
				fail := t.Fatalf
				fail("lease id = %d", 5)
				t.Error("not reached")
			},
			want: []string{"lease id = 5"},
		},
		{
			name: "error lets the body continue",
			body: func(t testing.TB) {
				t.Error("first")
				t.Error("second", 2)
				if !t.Failed() {
					t.Error("Failed() = false after an error")
				}
			},
			want: []string{"first", "second 2"},
		},
		{
			name: "fail now without a message",
			body: func(t testing.TB) {
				t.FailNow()
			},
			want: []string{"failed without a message"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := observeFailure(t, tt.body)
			if strings.Join(got, "|") != strings.Join(tt.want, "|") {
				t.Errorf("observeFailure() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestMatchesDifference(t *testing.T) {
	diff := difference{failure: "lease id"}
	tests := []struct {
		name     string
		failures []string
		want     bool
	}{
		{"no failure", nil, false},
		{"the listed failure", []string{"lease id = 5, want unique"}, true},
		{"another failure", []string{"context deadline exceeded"}, false},
		{"the listed failure after another one", []string{"context deadline exceeded", "lease id = 5"}, false},
		{"another failure after the listed one", []string{"lease id = 5", "value lost"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := diff.matches(tt.failures); got != tt.want {
				t.Errorf("matches(%q) = %v, want %v", tt.failures, got, tt.want)
			}
		})
	}
}

// The README table is what people read, knownDifferences is what the tests
// enforce: every enforced difference has to be documented.
func TestKnownDifferencesAreDocumented(t *testing.T) {
	readme, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	for name, diff := range knownDifferences {
		if diff.reason == "" || diff.failure == "" {
			t.Errorf("%s: a known difference needs a reason and the failure it shows up as", name)
		}
		if !strings.Contains(string(readme), "| `"+name+"` ") {
			t.Errorf("%s is in knownDifferences but has no row in README.md", name)
		}
	}
}
