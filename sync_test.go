package pauser

import (
	"strconv"
	"testing"

	"github.com/davecgh/go-spew/spew"
	"github.com/stretchr/testify/assert"
)

func TestReg(t *testing.T) {
	matches := regImageVersion.FindStringSubmatch("Flatcar Container Linux by Kinvolk 2905.2.3 (Oklo)")

	spew.Dump(matches)
}

func TestCreatePatch(t *testing.T) {
	const annotation = "flatcar-linux-update.v1.flatcar-linux.net/reboot-paused"
	paused := true
	patch := createPatch(JSONPATCH_ADD, annotation, paused)

	assert.Equal(t, JSONPATCH_ADD, patch[0].Op)
	assert.Equal(t, "/metadata/annotations/flatcar-linux-update.v1.flatcar-linux.net~1reboot-paused", patch[0].Path)
	testPaused, err := strconv.ParseBool(patch[0].Value)
	if err != nil {
		t.Error(err)
	}
	assert.Equal(t, paused, testPaused)
}

func TestOldest(t *testing.T) {
	tests := map[string]struct {
		a, b, expected string
	}{
		"a is oldest (0)": {
			a:        "2905.2.3",
			b:        "2906.2.3",
			expected: "2905.2.3",
		},
		"a is oldest (1)": {
			a:        "2905.2.3",
			b:        "2905.3.3",
			expected: "2905.2.3",
		},
		"a is oldest (2)": {
			a:        "2905.2.3",
			b:        "2905.2.4",
			expected: "2905.2.3",
		},
		"b is oldest (0)": {
			a:        "2906.2.3",
			b:        "2905.2.3",
			expected: "2905.2.3",
		},
		"b is oldest (1)": {
			a:        "2905.3.3",
			b:        "2905.2.3",
			expected: "2905.2.3",
		},
		"b is oldest (2)": {
			a:        "2905.2.4",
			b:        "2905.2.3",
			expected: "2905.2.3",
		},
		"a is empty": {
			a:        "",
			b:        "2020",
			expected: "2020",
		},
		"b is empty": {
			a:        "2020",
			b:        "",
			expected: "2020",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			res := oldest(tc.a, tc.b)
			if res != tc.expected {
				t.Errorf("expected %q, got %q", tc.expected, res)
			}
		})
	}
}
