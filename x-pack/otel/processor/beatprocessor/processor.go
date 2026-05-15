// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

package beatprocessor

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go.opentelemetry.io/collector/component"

	"github.com/elastic/beats/v7/libbeat/beat"
	"github.com/elastic/beats/v7/libbeat/conditions"
	"github.com/elastic/beats/v7/libbeat/otel/otelmap"
	"github.com/elastic/beats/v7/libbeat/processors"
	"github.com/elastic/beats/v7/libbeat/processors/actions/addfields"
	"github.com/elastic/beats/v7/libbeat/processors/add_cloud_metadata"
	"github.com/elastic/beats/v7/libbeat/processors/add_docker_metadata"
	"github.com/elastic/beats/v7/libbeat/processors/add_host_metadata"
	"github.com/elastic/beats/v7/libbeat/processors/add_kubernetes_metadata"
	"github.com/elastic/elastic-agent-libs/config"
	"github.com/elastic/elastic-agent-libs/logp"
	"github.com/elastic/elastic-agent-libs/mapstr"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/processor"
	"go.uber.org/zap"
)

// conditionalInner is implemented by WhenProcessor and ClosingWhenProcessor.
// It exposes the inner processor and its gate condition so beatprocessor can
// evaluate conditions against the live pdata body without a full AsRaw pass.
type conditionalInner interface {
	Inner() beat.Processor
	Condition() conditions.Condition
}

// processorEntry holds a classified beat.Processor for use in ConsumeLogs.
type processorEntry struct {
	// proc is the full (possibly condition-wrapped) processor. Used for the
	// legacy beat.Event round-trip path.
	proc beat.Processor

	// enricher is non-nil when the inner processor implements PdataEnricher,
	// enabling the native pdata path (no beat.Event round-trip).
	enricher processors.PdataEnricher

	// condition is non-nil when proc is a WhenProcessor (or
	// ClosingWhenProcessor) wrapping a PdataEnricher. The condition is
	// evaluated against the live pdata body via pdataValuesMap so that no
	// AsRaw deserialization is needed.
	condition conditions.Condition
}

type beatProcessor struct {
	logger      *zap.Logger
	entries     []processorEntry
	forceLegacy bool
}

func newBeatProcessor(set processor.Settings, cfg *Config) (*beatProcessor, error) {
	bp := &beatProcessor{
		logger:      set.Logger,
		forceLegacy: cfg.ForceLegacy,
	}

	logpLogger, err := logp.ConfigureWithCoreLocal(logp.Config{}, set.Logger.Core())
	if err != nil {
		return nil, fmt.Errorf("failed to configure logp logger: %w", err)
	}

	for _, processorNameAndConfig := range cfg.Processors {
		proc, err := createProcessor(processorNameAndConfig, logpLogger)
		if err != nil {
			return nil, fmt.Errorf("failed to create processor: %w", err)
		}
		if proc == nil {
			continue
		}
		bp.logger.Info("Configured Beat processor", zap.String("processor_name", proc.String()))
		bp.entries = append(bp.entries, classifyProcessor(proc))
	}

	return bp, nil
}

// classifyProcessor inspects proc and returns a processorEntry with the native
// enricher fields populated when possible.
func classifyProcessor(proc beat.Processor) processorEntry {
	entry := processorEntry{proc: proc}

	// Unwrap a WhenProcessor to reach the inner processor.
	if ci, ok := proc.(conditionalInner); ok {
		if e, ok := ci.Inner().(processors.PdataEnricher); ok {
			entry.enricher = e
			entry.condition = ci.Condition()
		}
		return entry
	}

	if e, ok := proc.(processors.PdataEnricher); ok {
		entry.enricher = e
	}
	return entry
}

// createProcessor creates a Beat processor using the provided configuration.
// The configuration is expected to be a map with a single key containing the processor name
// and the processor's configuration as the value for that key.
// For example: {"add_host_metadata":{"netinfo":{"enabled":false}}}
func createProcessor(processorNameAndConfig map[string]any, logpLogger *logp.Logger) (beat.Processor, error) {
	if len(processorNameAndConfig) == 0 {
		return nil, nil
	}
	if len(processorNameAndConfig) > 1 {
		if len(processorNameAndConfig) < 10 {
			configKeys := make([]string, 0, len(processorNameAndConfig))
			for k := range processorNameAndConfig {
				configKeys = append(configKeys, k)
			}
			return nil, fmt.Errorf("expected single processor name but got %v: %v", len(processorNameAndConfig), configKeys)
		}
		return nil, fmt.Errorf("expected single processor name but got %v", len(processorNameAndConfig))
	}

	for processorName, processorConfig := range processorNameAndConfig {
		processorConfig, configError := config.NewConfigFrom(processorConfig)
		if configError != nil {
			return nil, fmt.Errorf("failed to create config for processor '%s': %w", processorName, configError)
		}

		var constructor processors.Constructor

		switch processorName {
		case "add_cloud_metadata":
			constructor = add_cloud_metadata.New
		case "add_docker_metadata":
			constructor = add_docker_metadata.New
		case "add_fields":
			constructor = addfields.CreateAddFields
		case "add_host_metadata":
			constructor = add_host_metadata.New
		case "add_kubernetes_metadata":
			constructor = add_kubernetes_metadata.New
		default:
			return nil, fmt.Errorf("invalid processor name '%s'", processorName)
		}

		// Wrap the constructor with NewConditional so that `when` conditions
		// configured on the processor are honored.
		processorInstance, createProcessorError := processors.NewConditional(constructor)(processorConfig, logpLogger)
		if createProcessorError != nil {
			return nil, fmt.Errorf("failed to create processor '%s': %w", processorName, createProcessorError)
		}

		return processorInstance, nil
	}

	return nil, errors.New("malformed processor config")
}

func (p *beatProcessor) Start(_ context.Context, _ component.Host) error {
	return nil
}

func (p *beatProcessor) Shutdown(_ context.Context) error {
	return nil
}

func (p *beatProcessor) ConsumeLogs(_ context.Context, logs plog.Logs) (plog.Logs, error) {
	if len(p.entries) == 0 {
		return logs, nil
	}

	for _, resourceLogs := range logs.ResourceLogs().All() {
		for _, scopeLogs := range resourceLogs.ScopeLogs().All() {
			for _, logRecord := range scopeLogs.LogRecords().All() {
				p.processLogRecord(logRecord)
			}
		}
	}

	return logs, nil
}

// processLogRecord enriches a single log record by running all configured
// processors. Processors that implement processors.PdataEnricher are applied
// via the native pdata path (pure pcommon.Map-to-pcommon.Map copies, no
// beat.Event round-trip). All others fall back to the legacy beat.Event path.
//
// The lazy *beat.Event is created (via AsRaw) only when a legacy processor
// actually needs it. After any native write to the pdata body the cached event
// is invalidated so subsequent condition checks reflect the updated state.
func (p *beatProcessor) processLogRecord(logRecord plog.LogRecord) {
	var (
		beatEvent   *beat.Event
		dirtyFields bool // beat.Event.Fields was modified by a legacy processor
	)

	for i := range p.entries {
		entry := &p.entries[i]

		if entry.enricher != nil && !p.forceLegacy {
			if native := p.tryNativeEnrich(entry, logRecord); native {
				// Native write succeeded; invalidate any cached beat.Event so
				// subsequent conditions see the updated pdata body.
				beatEvent = nil
				dirtyFields = false
				continue
			}
			// PdataEnricher signalled it needs deeper event inspection.
			// Fall through to the legacy path.
		}

		// Legacy beat.Event path: create the event lazily from the current
		// pdata body state (which may already include native-written fields).
		if beatEvent == nil {
			beatEvent = unpackBeatEventFromOTelLogRecord(logRecord)
			dirtyFields = false
		}

		processedEvent, err := entry.proc.Run(beatEvent)
		if err != nil {
			p.logger.Error("error processing Beat event", zap.Error(err))
			continue
		}
		if processedEvent == nil {
			beatEvent = nil
			dirtyFields = false
			break
		}
		beatEvent = processedEvent
		dirtyFields = true
	}

	// Write back only when the legacy path modified the event.
	if dirtyFields && beatEvent != nil {
		if err := packBeatEventIntoOTelLogRecord(beatEvent, logRecord); err != nil {
			p.logger.Error("error converting processed Beat event to OTel log record", zap.Error(err))
		}
	}
}

// tryNativeEnrich attempts to apply entry's PdataEnricher directly to the
// pdata log record body. Returns true when enrichment was applied (or skipped
// due to a failed condition), and false when the enricher requires deeper body
// inspection that only the beat.Event path can perform.
func (p *beatProcessor) tryNativeEnrich(entry *processorEntry, logRecord plog.LogRecord) bool {
	body := logRecord.Body().Map()

	if entry.condition != nil {
		// Evaluate the condition against the live pdata body without
		// deserialising it. pdataValuesMap implements conditions.ValuesMap
		// by reading pdata values lazily for only the fields the condition
		// actually queries.
		if !entry.condition.Check(pdataValuesMap{m: body}) {
			return true // condition not met; enrichment skipped, no round-trip needed
		}
	}

	keyExists := func(key string) bool {
		_, ok := body.Get(key)
		return ok
	}
	ok, err := entry.enricher.EnrichPdataMap(body, keyExists)
	if err != nil {
		p.logger.Error("error enriching pdata log record body", zap.Error(err))
	}
	return ok
}

func unpackBeatEventFromOTelLogRecord(logRecord plog.LogRecord) *beat.Event {
	return &beat.Event{
		Timestamp: logRecord.Timestamp().AsTime(),
		Meta:      mapstr.M{},
		Fields:    logRecord.Body().Map().AsRaw(),
	}
}

func packBeatEventIntoOTelLogRecord(beatEvent *beat.Event, logRecord plog.LogRecord) error {
	return otelmap.FromMapstr(logRecord.Body().Map(), beatEvent.Fields)
}

// pdataValuesMap implements conditions.ValuesMap over a pcommon.Map so that
// conditions can be evaluated against a pdata log record body without
// deserialising the entire body via AsRaw.
//
// GetValue supports dot-notation keys (e.g. "host.name") by recursively
// descending into nested pcommon.Map values.
type pdataValuesMap struct {
	m pcommon.Map
}

// GetValue implements conditions.ValuesMap.
func (v pdataValuesMap) GetValue(key string) (interface{}, error) {
	head, tail, nested := strings.Cut(key, ".")

	val, ok := v.m.Get(head)
	if !ok {
		return nil, fmt.Errorf("key not found: %s", key)
	}

	if !nested {
		return val.AsRaw(), nil
	}

	if val.Type() != pcommon.ValueTypeMap {
		return nil, fmt.Errorf("value at %q is not a map", head)
	}
	return pdataValuesMap{m: val.Map()}.GetValue(tail)
}
