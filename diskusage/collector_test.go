package diskusage

import (
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

type fakeSource struct {
	samples []Sample
	health  Health
}

func (f fakeSource) Snapshot() ([]Sample, Health) { return f.samples, f.health }

func TestCollectorExposition(t *testing.T) {
	src := fakeSource{
		samples: []Sample{{Container: Container{ID: "1", Name: "web", ServiceID: "s1", DeploymentID: "d1"}, Bytes: 100, Inodes: 7}},
		health:  Health{Supported: true, LastCompleted: time.Unix(1700000000, 0), Errors: 2, MeasureSeconds: 1.5},
	}
	want := `
# HELP cs_container_writable_bytes Size of the container's writable layer in bytes.
# TYPE cs_container_writable_bytes gauge
cs_container_writable_bytes{container_label_com_computestacks_deployment_id="d1",container_label_com_computestacks_service_id="s1",name="web"} 100
# HELP cs_container_writable_inodes Inodes used by the container's writable layer.
# TYPE cs_container_writable_inodes gauge
cs_container_writable_inodes{container_label_com_computestacks_deployment_id="d1",container_label_com_computestacks_service_id="s1",name="web"} 7
# HELP cs_container_writable_scan_containers Containers with a measured value.
# TYPE cs_container_writable_scan_containers gauge
cs_container_writable_scan_containers 1
# HELP cs_container_writable_scan_errors_total Errors while scanning or writing the metrics file.
# TYPE cs_container_writable_scan_errors_total counter
cs_container_writable_scan_errors_total 2
# HELP cs_container_writable_scan_last_completed_timestamp_seconds Unix time the last full pass finished; 0 until the first one.
# TYPE cs_container_writable_scan_last_completed_timestamp_seconds gauge
cs_container_writable_scan_last_completed_timestamp_seconds 1.7e+09
# HELP cs_container_writable_scan_measure_seconds_total Time spent measuring snapshots.
# TYPE cs_container_writable_scan_measure_seconds_total counter
cs_container_writable_scan_measure_seconds_total 1.5
# HELP cs_container_writable_scan_supported 1 if the node uses the containerd image store and is scanned.
# TYPE cs_container_writable_scan_supported gauge
cs_container_writable_scan_supported 1
`
	if err := testutil.CollectAndCompare(NewCollector(src), strings.NewReader(want)); err != nil {
		t.Fatal(err)
	}
}

func TestCollectorDuplicateLabelSetKeepsNewest(t *testing.T) {
	t0 := time.Unix(1000, 0)
	mk := func(id string, b int64, at time.Time) Sample {
		return Sample{Container: Container{ID: id, Name: "web", ServiceID: "s", DeploymentID: "d"}, Bytes: b, MeasuredAt: at}
	}
	src := fakeSource{samples: []Sample{mk("old", 1, t0), mk("new", 2, t0.Add(time.Minute)), mk("older", 3, t0.Add(-time.Minute))}}
	want := `
# HELP cs_container_writable_bytes Size of the container's writable layer in bytes.
# TYPE cs_container_writable_bytes gauge
cs_container_writable_bytes{container_label_com_computestacks_deployment_id="d",container_label_com_computestacks_service_id="s",name="web"} 2
`
	if err := testutil.CollectAndCompare(NewCollector(src), strings.NewReader(want), "cs_container_writable_bytes"); err != nil {
		t.Fatal(err)
	}
}
