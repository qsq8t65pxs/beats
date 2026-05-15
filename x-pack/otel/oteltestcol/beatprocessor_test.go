// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

package oteltestcol

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAddHostMetadataNativeVsLegacy runs two pipelines inside a single OTel
// collector — one with the native pdata enrichment path (force_legacy: false)
// and one with the legacy beat.Event round-trip path (force_legacy: true) —
// both configured with add_host_metadata. A single filebeatreceiver benchmark
// event is fanned out to both pipelines. The test asserts that both pipelines
// produce a log record with identical body contents.
func TestAddHostMetadataNativeVsLegacy(t *testing.T) {
	nativeSink := &LogSink{}
	legacySink := &LogSink{}

	nativeID := fmt.Sprintf("native-%s", t.Name())
	legacyID := fmt.Sprintf("legacy-%s", t.Name())

	RegisterSink(nativeID, nativeSink)
	RegisterSink(legacyID, legacySink)
	t.Cleanup(func() {
		UnregisterSink(nativeID)
		UnregisterSink(legacyID)
	})

	cfg := fmt.Sprintf(`receivers:
  filebeatreceiver:
    filebeat:
      inputs:
        - type: benchmark
          enabled: true
          message: "test message"
          count: 1
    processors: ~
    logging:
      level: error
    queue.mem.flush.timeout: 0s
processors:
  beat/native:
    processors:
      - add_host_metadata: {}
    force_legacy: false
  beat/legacy:
    processors:
      - add_host_metadata: {}
    force_legacy: true
exporters:
  logsink/native:
    sink_id: %q
  logsink/legacy:
    sink_id: %q
service:
  pipelines:
    logs/native:
      receivers:
        - filebeatreceiver
      processors:
        - beat/native
      exporters:
        - logsink/native
    logs/legacy:
      receivers:
        - filebeatreceiver
      processors:
        - beat/legacy
      exporters:
        - logsink/legacy
  telemetry:
    logs:
      level: ERROR
    metrics:
      level: none
`, nativeID, legacyID)

	col := New(t, cfg)
	require.NotNil(t, col)

	require.Eventually(t, func() bool {
		return nativeSink.LogCount() >= 1 && legacySink.LogCount() >= 1
	}, 30*time.Second, 50*time.Millisecond, "timed out waiting for events in both sinks")

	nativeLogs := nativeSink.AllLogs()
	legacyLogs := legacySink.AllLogs()

	require.NotEmpty(t, nativeLogs, "native sink received no logs")
	require.NotEmpty(t, legacyLogs, "legacy sink received no logs")

	// Extract the first log record body from each sink.
	nativeBody := nativeLogs[0].ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Map().AsRaw()
	legacyBody := legacyLogs[0].ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Map().AsRaw()

	// Both pipelines must produce identical body contents.
	assert.Equal(t, legacyBody, nativeBody,
		"native and legacy add_host_metadata pipelines produced different log bodies")

	// Sanity check: add_host_metadata must have enriched the event with host fields.
	_, hasHost := nativeBody["host"]
	assert.True(t, hasHost, "expected 'host' field from add_host_metadata in native output")

	msg, hasMsg := nativeBody["message"]
	assert.True(t, hasMsg, "expected 'message' field in native output")
	assert.Equal(t, "test message", msg, "unexpected message value in native output")
}
