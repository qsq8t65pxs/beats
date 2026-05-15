// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

package oteltestcol

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

// collectorConfig returns an OTel collector YAML config that wires a
// filebeatreceiver (benchmark input) through the beatprocessor into the logsink
// exporter identified by sinkID. forceLegacy controls whether the beatprocessor
// uses the legacy beat.Event round-trip path (true) or the native pdata path (false).
func collectorConfig(sinkID string, count int, forceLegacy bool) string {
	return fmt.Sprintf(`receivers:
  filebeatreceiver:
    filebeat:
      inputs:
        - type: benchmark
          enabled: true
          message: "bench message"
          count: %d
    processors: ~
    logging:
      level: error
    queue.mem.flush.timeout: 0s
processors:
  beat:
    processors:
      - add_host_metadata: {}
    force_legacy: %v
exporters:
  logsink:
    sink_id: %q
service:
  pipelines:
    logs:
      receivers:
        - filebeatreceiver
      processors:
        - beat
      exporters:
        - logsink
  telemetry:
    logs:
      level: ERROR
    metrics:
      level: none
`, count, forceLegacy, sinkID)
}

// bodyFields extracts the top-level keys present in the pdata body map of every
// log record across all batches in logs. It returns a sorted, deduplicated
// slice of key names. Used to compare structural equality of pipeline outputs.
func bodyFields(logs []plog.Logs) []string {
	seen := map[string]struct{}{}
	for _, batch := range logs {
		for _, rl := range batch.ResourceLogs().All() {
			for _, sl := range rl.ScopeLogs().All() {
				for _, lr := range sl.LogRecords().All() {
					lr.Body().Map().Range(func(k string, _ pcommon.Value) bool {
						seen[k] = struct{}{}
						return true
					})
				}
			}
		}
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// TestBeatProcessorPipelinesMatch verifies that the native pdata path and the
// legacy beat.Event path produce structurally identical output (same top-level
// body field names) for the same input.
func TestBeatProcessorPipelinesMatch(t *testing.T) {
	const eventCount = 5

	nativeSink := &LogSink{}
	legacySink := &LogSink{}

	RegisterSink("native", nativeSink)
	RegisterSink("legacy", legacySink)
	t.Cleanup(func() {
		UnregisterSink("native")
		UnregisterSink("legacy")
	})

	nativeCol := New(t, collectorConfig("native", eventCount, false))
	legacyCol := New(t, collectorConfig("legacy", eventCount, true))
	require.NotNil(t, nativeCol)
	require.NotNil(t, legacyCol)

	require.Eventually(t, func() bool {
		return nativeSink.LogCount() >= eventCount && legacySink.LogCount() >= eventCount
	}, 30*time.Second, 50*time.Millisecond, "timed out waiting for events")

	nativeFields := bodyFields(nativeSink.AllLogs())
	legacyFields := bodyFields(legacySink.AllLogs())

	assert.Equal(t, legacyFields, nativeFields,
		"native and legacy pipelines produced different body field sets")

	// Both paths must have added at least the host.name field from add_host_metadata.
	assert.Contains(t, nativeFields, "host",
		"expected 'host' field from add_host_metadata in native output")
	assert.Contains(t, legacyFields, "host",
		"expected 'host' field from add_host_metadata in legacy output")
}

// BenchmarkNativePipeline measures throughput of the native pdata enrichment
// path (force_legacy: false) end-to-end through the OTel collector.
func BenchmarkNativePipeline(b *testing.B) {
	benchmarkPipeline(b, false)
}

// BenchmarkLegacyPipeline measures throughput of the legacy beat.Event
// round-trip path (force_legacy: true) end-to-end through the OTel collector.
func BenchmarkLegacyPipeline(b *testing.B) {
	benchmarkPipeline(b, true)
}

func benchmarkPipeline(b *testing.B, forceLegacy bool) {
	b.Helper()

	const batchSize = 10_000

	label := "native"
	if forceLegacy {
		label = "legacy"
	}
	sinkID := "bench-" + label

	sink := &LogSink{}
	RegisterSink(sinkID, sink)
	b.Cleanup(func() { UnregisterSink(sinkID) })

	// Start collector once; the benchmark input will emit batchSize events per
	// iteration. We restart the collector for each b.N iteration by counting
	// received events and timing the delivery window ourselves.
	//
	// Because we cannot restart the receiver mid-test, we use a single large
	// count equal to b.N * batchSize and measure total wall time.
	totalEvents := b.N * batchSize
	cfg := collectorConfig(sinkID, totalEvents, forceLegacy)

	b.ResetTimer()
	col := New(b, cfg)
	require.NotNil(b, col)

	start := time.Now()
	require.Eventually(b, func() bool {
		return sink.LogCount() >= totalEvents
	}, 5*time.Minute, 10*time.Millisecond)
	elapsed := time.Since(start)
	b.StopTimer()

	eventsPerSec := float64(totalEvents) / elapsed.Seconds()
	b.ReportMetric(eventsPerSec, "events/s")
	b.ReportMetric(elapsed.Seconds()/float64(b.N), "s/iter")
}
