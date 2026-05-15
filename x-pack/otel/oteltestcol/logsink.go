// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

package oteltestcol

import (
	"context"
	"fmt"
	"sync"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/pdata/plog"
)

// LogSink captures plog.Logs objects that flow through it. It is thread-safe.
type LogSink struct {
	mu       sync.Mutex
	logs     []plog.Logs
	logCount int
}

// Consume appends logs to the sink and increments the log record counter.
func (s *LogSink) Consume(logs plog.Logs) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logs = append(s.logs, logs)
	for _, rl := range logs.ResourceLogs().All() {
		for _, sl := range rl.ScopeLogs().All() {
			s.logCount += sl.LogRecords().Len()
		}
	}
}

// LogCount returns the total number of log records received so far.
func (s *LogSink) LogCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.logCount
}

// AllLogs returns a snapshot of all received plog.Logs batches.
func (s *LogSink) AllLogs() []plog.Logs {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]plog.Logs, len(s.logs))
	copy(out, s.logs)
	return out
}

// Reset clears all captured logs and resets the counter.
func (s *LogSink) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logs = nil
	s.logCount = 0
}

var (
	sinksMu sync.Mutex
	sinks   = map[string]*LogSink{}
)

// RegisterSink makes sink available under id for the logsink exporter.
// Call UnregisterSink in test cleanup to avoid leaking state.
func RegisterSink(id string, sink *LogSink) {
	sinksMu.Lock()
	defer sinksMu.Unlock()
	sinks[id] = sink
}

// UnregisterSink removes the sink registered under id.
func UnregisterSink(id string) {
	sinksMu.Lock()
	defer sinksMu.Unlock()
	delete(sinks, id)
}

func lookupSink(id string) (*LogSink, bool) {
	sinksMu.Lock()
	defer sinksMu.Unlock()
	s, ok := sinks[id]
	return s, ok
}

// logsinkExporterConfig holds the configuration for the logsink exporter.
type logsinkExporterConfig struct {
	SinkID string `mapstructure:"sink_id"`
}

var logsinkType = component.MustNewType("logsink")

// NewLogsinkFactory returns an exporter.Factory for the in-memory logsink exporter.
func NewLogsinkFactory() exporter.Factory {
	return exporter.NewFactory(
		logsinkType,
		func() component.Config { return &logsinkExporterConfig{} },
		exporter.WithLogs(createLogsinkExporter, component.StabilityLevelDevelopment),
	)
}

func createLogsinkExporter(_ context.Context, _ exporter.Settings, cfg component.Config) (exporter.Logs, error) {
	c := cfg.(*logsinkExporterConfig)
	return &logsinkExporter{sinkID: c.SinkID}, nil
}

type logsinkExporter struct {
	sinkID string
}

func (e *logsinkExporter) Start(_ context.Context, _ component.Host) error { return nil }
func (e *logsinkExporter) Shutdown(_ context.Context) error                 { return nil }
func (e *logsinkExporter) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: false}
}

func (e *logsinkExporter) ConsumeLogs(_ context.Context, logs plog.Logs) error {
	sink, ok := lookupSink(e.sinkID)
	if !ok {
		return fmt.Errorf("logsink: no sink registered with id %q", e.sinkID)
	}
	sink.Consume(logs)
	return nil
}
