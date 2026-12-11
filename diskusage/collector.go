package diskusage

import (
	"github.com/prometheus/client_golang/prometheus"
)

type collector struct {
	src interface{ Snapshot() ([]Sample, Health) }

	bytes, inodes                                         *prometheus.Desc
	supported, lastCompleted, containers, errors, measure *prometheus.Desc
}

// NewCollector returns a Collector that reports a snapshot of src on each collection.
func NewCollector(src interface{ Snapshot() ([]Sample, Health) }) prometheus.Collector {
	labels := []string{"name", "container_label_com_computestacks_service_id", "container_label_com_computestacks_deployment_id"}
	return &collector{
		src:           src,
		bytes:         prometheus.NewDesc("cs_container_writable_bytes", "Size of the container's writable layer in bytes.", labels, nil),
		inodes:        prometheus.NewDesc("cs_container_writable_inodes", "Inodes used by the container's writable layer.", labels, nil),
		supported:     prometheus.NewDesc("cs_container_writable_scan_supported", "1 if the node uses the containerd image store and is scanned.", nil, nil),
		lastCompleted: prometheus.NewDesc("cs_container_writable_scan_last_completed_timestamp_seconds", "Unix time the last full pass finished; 0 until the first one.", nil, nil),
		containers:    prometheus.NewDesc("cs_container_writable_scan_containers", "Containers with a measured value.", nil, nil),
		errors:        prometheus.NewDesc("cs_container_writable_scan_errors_total", "Errors while scanning or writing the metrics file.", nil, nil),
		measure:       prometheus.NewDesc("cs_container_writable_scan_measure_seconds_total", "Time spent measuring snapshots.", nil, nil),
	}
}

func (c *collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.bytes, c.inodes, c.supported, c.lastCompleted, c.containers, c.errors, c.measure} {
		ch <- d
	}
}

func (c *collector) Collect(ch chan<- prometheus.Metric) {
	samples, h := c.src.Snapshot()

	// One series per label set: keep the most recently measured entry.
	type key struct{ name, svc, dep string }
	newest := make(map[key]Sample, len(samples))
	for _, s := range samples {
		k := key{s.Name, s.ServiceID, s.DeploymentID}
		if cur, ok := newest[k]; !ok || s.MeasuredAt.After(cur.MeasuredAt) {
			newest[k] = s
		}
	}
	for k, s := range newest {
		emit(ch, c.bytes, prometheus.GaugeValue, float64(s.Bytes), k.name, k.svc, k.dep)
		emit(ch, c.inodes, prometheus.GaugeValue, float64(s.Inodes), k.name, k.svc, k.dep)
	}

	var sup, last float64
	if h.Supported {
		sup = 1
	}
	if !h.LastCompleted.IsZero() {
		last = float64(h.LastCompleted.Unix())
	}
	emit(ch, c.supported, prometheus.GaugeValue, sup)
	emit(ch, c.lastCompleted, prometheus.GaugeValue, last)
	emit(ch, c.containers, prometheus.GaugeValue, float64(len(samples)))
	emit(ch, c.errors, prometheus.CounterValue, float64(h.Errors))
	emit(ch, c.measure, prometheus.CounterValue, h.MeasureSeconds)
}

// emit skips a metric that cannot be built (e.g. invalid label value) so a
// bad container never fails the whole scrape.
func emit(ch chan<- prometheus.Metric, d *prometheus.Desc, t prometheus.ValueType, v float64, labels ...string) {
	m, err := prometheus.NewConstMetric(d, t, v, labels...)
	if err != nil {
		return
	}
	ch <- m
}
