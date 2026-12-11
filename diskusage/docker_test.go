package diskusage

import "testing"

func TestSnapshotterFromInfo(t *testing.T) {
	cases := []struct {
		name   string
		driver string
		status [][2]string
		want   string
		ok     bool
	}{
		{"containerd store", "overlayfs", [][2]string{{"driver-type", "io.containerd.snapshotter.v1"}}, "overlayfs", true},
		{"overlay2", "overlay2", [][2]string{{"Backing Filesystem", "extfs"}, {"Supports d_type", "true"}}, "", false},
		{"empty", "", nil, "", false},
		{"empty driver with marker", "", [][2]string{{"driver-type", "io.containerd.snapshotter.v1"}}, "", false},
		{"other driver-type", "x", [][2]string{{"driver-type", "other"}}, "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, ok := snapshotterFromInfo(c.driver, c.status)
			if got != c.want || ok != c.ok {
				t.Fatalf("got (%q,%v), want (%q,%v)", got, ok, c.want, c.ok)
			}
		})
	}
}
