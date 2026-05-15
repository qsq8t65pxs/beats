// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

package beatprocessor

import (
	"context"
	"fmt"
	"testing"

	"github.com/elastic/beats/v7/libbeat/beat"
	"github.com/elastic/beats/v7/libbeat/conditions"
	"github.com/elastic/elastic-agent-libs/config"
	"github.com/elastic/elastic-agent-libs/logp"
	"github.com/elastic/elastic-agent-libs/mapstr"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"
)

func TestConsumeLogs(t *testing.T) {
	// Arrange
	beatProcessor := &beatProcessor{
		logger: zap.NewNop(),
		entries: []processorEntry{
			classifyProcessor(mockProcessor{
				runFunc: func(event *beat.Event) (*beat.Event, error) {
					event.Fields["host"] = mapstr.M{"name": "test-host"}
					return event, nil
				},
			}),
		},
	}

	logs := plog.NewLogs()
	resourceLogs := logs.ResourceLogs().AppendEmpty()
	scopeLogs := resourceLogs.ScopeLogs().AppendEmpty()
	for i := range 2 {
		logRecord := scopeLogs.LogRecords().AppendEmpty()
		logRecord.Body().SetEmptyMap()
		logRecord.Body().Map().PutStr("message", fmt.Sprintf("test log message %v", i))
	}

	// Act
	processedLogs, err := beatProcessor.ConsumeLogs(context.Background(), logs)
	require.NoError(t, err)

	// Assert
	for _, resourceLogs := range processedLogs.ResourceLogs().All() {
		for _, scopeLogs := range resourceLogs.ScopeLogs().All() {
			for i, logRecord := range scopeLogs.LogRecords().All() {
				// Verify that the original contents of the log is unchanged.
				messageAttribute, found := logRecord.Body().Map().Get("message")
				assert.True(t, found, "'message' not found in log record")
				assert.Equal(t, fmt.Sprintf("test log message %v", i), messageAttribute.Str())

				// Verify that the host attribute is added.
				hostAttribute, found := logRecord.Body().Map().Get("host")
				assert.True(t, found, "'host' not found in log record")
				nameAttribute, found := hostAttribute.Map().Get("name")
				assert.True(t, found, "'name' not found in 'host' attribute")
				assert.Equal(t, "test-host", nameAttribute.Str())
			}
		}
	}
}

func TestCreateProcessor(t *testing.T) {
	t.Run("nil config returns nil processor", func(t *testing.T) {
		processor, err := createProcessor(nil, testLogger())
		require.NoError(t, err)
		assert.Nil(t, processor)
	})

	t.Run("empty config returns nil processor", func(t *testing.T) {
		processor, err := createProcessor(map[string]any{}, testLogger())
		require.NoError(t, err)
		assert.Nil(t, processor)
	})

	t.Run("multiple processor names in config returns error", func(t *testing.T) {
		_, err := createProcessor(map[string]any{
			"add_host_metadata": map[string]any{},
			"another_key":       map[string]any{},
		}, testLogger())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "expected single processor name")
	})

	t.Run("unknown processor returns error", func(t *testing.T) {
		_, err := createProcessor(map[string]any{
			"unknown_processor": map[string]any{},
		}, testLogger())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid processor name 'unknown_processor'")
	})

	t.Run("valid add_cloud_metadata processor config returns processor", func(t *testing.T) {
		processor, err := createProcessor(map[string]any{
			"add_cloud_metadata": map[string]any{},
		}, testLogger())
		require.NoError(t, err)
		require.NotNil(t, processor)
		assert.Equal(t, "add_cloud_metadata", processor.String()[:len("add_cloud_metadata")])
	})

	t.Run("valid add_docker_metadata processor config returns processor", func(t *testing.T) {
		processor, err := createProcessor(map[string]any{
			"add_docker_metadata": map[string]any{},
		}, testLogger())
		require.NoError(t, err)
		require.NotNil(t, processor)
		assert.Equal(t, "add_docker_metadata", processor.String()[:len("add_docker_metadata")])
	})

	t.Run("valid add_fields processor config returns processor", func(t *testing.T) {
		processor, err := createProcessor(map[string]any{
			"add_fields": map[string]any{
				"fields": map[string]any{
					"env": "staging",
				},
			},
		}, testLogger())
		require.NoError(t, err)
		require.NotNil(t, processor)
		assert.Equal(t, "add_fields", processor.String()[:len("add_fields")])
	})

	t.Run("valid add_host_metadata processor config returns processor", func(t *testing.T) {
		processor, err := createProcessor(map[string]any{
			"add_host_metadata": map[string]any{},
		}, testLogger())
		require.NoError(t, err)
		require.NotNil(t, processor)
		assert.Equal(t, "add_host_metadata", processor.String()[:len("add_host_metadata")])
	})

	t.Run("valid add_kubernetes_metadata processor config returns processor", func(t *testing.T) {
		processor, err := createProcessor(map[string]any{
			"add_kubernetes_metadata": map[string]any{},
		}, testLogger())
		require.NoError(t, err)
		require.NotNil(t, processor)
		assert.Equal(t, "add_kubernetes_metadata", processor.String()[:len("add_kubernetes_metadata")])
	})

	t.Run("when condition is honored and processor is skipped when condition is false", func(t *testing.T) {
		processor, err := createProcessor(map[string]any{
			"add_fields": map[string]any{
				"target": "",
				"fields": map[string]any{
					"enriched": "yes",
				},
				"when": map[string]any{
					"contains": map[string]any{
						"tags": "forwarded",
					},
				},
			},
		}, testLogger())
		require.NoError(t, err)
		require.NotNil(t, processor)
		assert.Contains(t, processor.String(), "condition=", "expected processor to be wrapped with a condition")

		event := &beat.Event{Fields: mapstr.M{"message": "hello"}}
		out, err := processor.Run(event)
		require.NoError(t, err)
		_, lookupErr := out.Fields.GetValue("enriched")
		assert.Error(t, lookupErr, "expected 'enriched' field to be absent when condition is not met")
	})

	t.Run("when condition is honored and processor runs when condition is true", func(t *testing.T) {
		processor, err := createProcessor(map[string]any{
			"add_fields": map[string]any{
				"target": "",
				"fields": map[string]any{
					"enriched": "yes",
				},
				"when": map[string]any{
					"contains": map[string]any{
						"tags": "forwarded",
					},
				},
			},
		}, testLogger())
		require.NoError(t, err)
		require.NotNil(t, processor)

		event := &beat.Event{Fields: mapstr.M{"message": "hello", "tags": []string{"forwarded"}}}
		out, err := processor.Run(event)
		require.NoError(t, err)
		val, err := out.Fields.GetValue("enriched")
		require.NoError(t, err, "expected 'enriched' field to be added when condition is met")
		assert.Equal(t, "yes", val)
	})

	t.Run("when.not.contains skips processor when matching tag is present", func(t *testing.T) {
		processor, err := createProcessor(map[string]any{
			"add_fields": map[string]any{
				"target": "",
				"fields": map[string]any{
					"enriched": "yes",
				},
				"when.not.contains.tags": "forwarded",
			},
		}, testLogger())
		require.NoError(t, err)
		require.NotNil(t, processor)

		event := &beat.Event{Fields: mapstr.M{"message": "hello", "tags": []string{"forwarded"}}}
		out, err := processor.Run(event)
		require.NoError(t, err)
		_, lookupErr := out.Fields.GetValue("enriched")
		assert.Error(t, lookupErr, "expected 'enriched' field to be absent when 'forwarded' tag is present")
	})

	t.Run("invalid when condition returns error", func(t *testing.T) {
		_, err := createProcessor(map[string]any{
			"add_host_metadata": map[string]any{
				"when": map[string]any{
					"not_a_real_condition": map[string]any{},
				},
			},
		}, testLogger())
		require.Error(t, err)
	})
}

// TestNativeEnrichmentPath verifies that PdataEnricher processors enrich the
// pdata body directly without a full beat.Event round-trip, and that processors
// using conditions are correctly evaluated against the live pdata body.
func TestNativeEnrichmentPath(t *testing.T) {
	t.Run("PdataEnricher processor enriches body directly", func(t *testing.T) {
		proc := &beatProcessor{
			logger: zap.NewNop(),
			entries: []processorEntry{
				classifyProcessor(mockMetadataProcessor{
					meta: mapstr.M{"enriched": "yes"},
				}),
			},
		}

		logs := plog.NewLogs()
		lr := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
		lr.Body().SetEmptyMap()
		lr.Body().Map().PutStr("message", "hello")

		out, err := proc.ConsumeLogs(context.Background(), logs)
		require.NoError(t, err)

		body := out.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Map()
		v, ok := body.Get("enriched")
		assert.True(t, ok)
		assert.Equal(t, "yes", v.Str())
		// Original field must be preserved.
		msg, ok := body.Get("message")
		assert.True(t, ok)
		assert.Equal(t, "hello", msg.Str())
	})

	t.Run("PdataEnricher with nil meta is a no-op", func(t *testing.T) {
		proc := &beatProcessor{
			logger: zap.NewNop(),
			entries: []processorEntry{
				classifyProcessor(mockMetadataProcessor{meta: nil}),
			},
		}

		logs := plog.NewLogs()
		lr := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
		lr.Body().SetEmptyMap()
		lr.Body().Map().PutStr("message", "hello")

		_, err := proc.ConsumeLogs(context.Background(), logs)
		require.NoError(t, err)
	})

	t.Run("condition evaluated against pdata body skips enrichment when not met", func(t *testing.T) {
		inner := mockMetadataProcessor{meta: mapstr.M{"enriched": "yes"}}
		mp, cond := makeConditionalEntry(t, inner, map[string]any{
			"contains": map[string]any{"tags": "wanted"},
		})
		proc := &beatProcessor{
			logger:  zap.NewNop(),
			entries: []processorEntry{mp},
		}
		_ = cond

		logs := plog.NewLogs()
		lr := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
		lr.Body().SetEmptyMap()
		lr.Body().Map().PutStr("message", "hello")
		// No "tags" field; condition should fail → enrichment skipped.

		out, err := proc.ConsumeLogs(context.Background(), logs)
		require.NoError(t, err)
		body := out.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Map()
		_, ok := body.Get("enriched")
		assert.False(t, ok, "enriched field should be absent when condition is not met")
	})

	t.Run("condition evaluated against pdata body applies enrichment when met", func(t *testing.T) {
		inner := mockMetadataProcessor{meta: mapstr.M{"enriched": "yes"}}
		mp, _ := makeConditionalEntry(t, inner, map[string]any{
			"contains": map[string]any{"tags": "wanted"},
		})
		proc := &beatProcessor{
			logger:  zap.NewNop(),
			entries: []processorEntry{mp},
		}

		logs := plog.NewLogs()
		lr := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
		lr.Body().SetEmptyMap()
		lr.Body().Map().PutStr("message", "hello")
		lr.Body().Map().FromRaw(map[string]any{
			"message": "hello",
			"tags":    []any{"wanted"},
		})

		out, err := proc.ConsumeLogs(context.Background(), logs)
		require.NoError(t, err)
		body := out.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Map()
		v, ok := body.Get("enriched")
		assert.True(t, ok, "enriched field should be present when condition is met")
		assert.Equal(t, "yes", v.Str())
	})
}

func TestPdataValuesMap(t *testing.T) {
	m := pcommon.NewMap()
	m.PutStr("flat", "value")
	nested := m.PutEmptyMap("parent")
	nested.PutStr("child", "nested-value")

	v := pdataValuesMap{m: m}

	t.Run("flat key", func(t *testing.T) {
		got, err := v.GetValue("flat")
		require.NoError(t, err)
		assert.Equal(t, "value", got)
	})

	t.Run("dot-notation nested key", func(t *testing.T) {
		got, err := v.GetValue("parent.child")
		require.NoError(t, err)
		assert.Equal(t, "nested-value", got)
	})

	t.Run("missing key returns error", func(t *testing.T) {
		_, err := v.GetValue("missing")
		assert.Error(t, err)
	})

	t.Run("dot-notation on non-map returns error", func(t *testing.T) {
		_, err := v.GetValue("flat.subkey")
		assert.Error(t, err)
	})
}

// makeConditionalEntry builds a processorEntry whose enricher is the given
// mockMetadataProcessor and whose condition is parsed from condConfig.
func makeConditionalEntry(t *testing.T, inner mockMetadataProcessor, condConfig map[string]any) (processorEntry, conditions.Condition) {
	t.Helper()
	cfg, err := config.NewConfigFrom(condConfig)
	require.NoError(t, err)
	var cc conditions.Config
	require.NoError(t, cfg.Unpack(&cc))
	cond, err := conditions.NewCondition(&cc, logp.NewNopLogger())
	require.NoError(t, err)
	return processorEntry{
		proc:      inner,
		enricher:  inner,
		condition: cond,
	}, cond
}

// mockMetadataProcessor implements both beat.Processor and PdataEnricher.
// When meta is nil EnrichPdataMap is a no-op (nothing to enrich).
type mockMetadataProcessor struct {
	meta mapstr.M
}

func (m mockMetadataProcessor) Run(event *beat.Event) (*beat.Event, error) {
	if m.meta != nil {
		event.Fields.DeepUpdate(m.meta)
	}
	return event, nil
}

func (m mockMetadataProcessor) String() string { return "mockMetadataProcessor" }

func (m mockMetadataProcessor) EnrichPdataMap(dst pcommon.Map, _ func(string) bool) (bool, error) {
	if m.meta == nil {
		return true, nil
	}
	for k, v := range m.meta {
		tmp := pcommon.NewValueEmpty()
		if err := tmp.FromRaw(v); err != nil {
			return true, err
		}
		tmp.CopyTo(dst.PutEmpty(k))
	}
	return true, nil
}

func testLogger() *logp.Logger {
	return logp.NewNopLogger()
}

type mockProcessor struct {
	runFunc func(event *beat.Event) (*beat.Event, error)
}

func (m mockProcessor) Run(event *beat.Event) (*beat.Event, error) {
	return m.runFunc(event)
}

func (m mockProcessor) String() string {
	return "mockProcessor"
}
