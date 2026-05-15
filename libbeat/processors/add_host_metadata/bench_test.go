// Licensed to Elasticsearch B.V. under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Elasticsearch B.V. licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package add_host_metadata

import (
	"testing"

	"github.com/elastic/beats/v7/libbeat/beat"
	"github.com/elastic/beats/v7/libbeat/otel/otelmap"
	"github.com/elastic/elastic-agent-libs/config"
	"github.com/elastic/elastic-agent-libs/logp"
	"github.com/elastic/elastic-agent-libs/mapstr"
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/stretchr/testify/require"
)

// BenchmarkEnrichPdataMap measures the native pdata hot path:
// pure pdata-to-pdata copy from the cached pcommon.Map into a dst map.
func BenchmarkEnrichPdataMap(b *testing.B) {
	proc, err := New(config.NewConfig(), logp.NewNopLogger())
	require.NoError(b, err)
	p := proc.(*addHostMetadata)
	p.config.ReplaceFields = true

	dst := pcommon.NewMap()
	dst.PutStr("message", "hello")

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		dst.Clear()
		dst.PutStr("message", "hello")
		keyExists := func(key string) bool {
			_, ok := dst.Get(key)
			return ok
		}
		_, _ = p.EnrichPdataMap(dst, keyExists)
	}
}

// BenchmarkRunLegacy measures the legacy beat.Event path for add_host_metadata
// so it can be compared directly against BenchmarkEnrichPdataMap.
func BenchmarkRunLegacy(b *testing.B) {
	proc, err := New(config.NewConfig(), logp.NewNopLogger())
	require.NoError(b, err)

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		event := &beat.Event{
			Fields: mapstr.M{"message": "hello"},
		}
		_, _ = proc.Run(event)
	}
}

// BenchmarkFullRoundTrip measures the full legacy round-trip that the beatprocessor
// performs: pdata body → AsRaw → beat.Event → Run → FromMapstr → pdata body.
// This is what the native path avoids.
func BenchmarkFullRoundTrip(b *testing.B) {
	proc, err := New(config.NewConfig(), logp.NewNopLogger())
	require.NoError(b, err)

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		// Simulate pdata body with one string field
		src := pcommon.NewMap()
		src.PutStr("message", "hello")

		// Step 1: AsRaw — pdata → Go map (what unpackBeatEventFromOTelLogRecord does)
		event := &beat.Event{
			Fields: src.AsRaw(),
		}

		// Step 2: processor.Run
		event, _ = proc.Run(event)
		if event == nil {
			continue
		}

		// Step 3: FromMapstr — Go map → pdata (what packBeatEventIntoOTelLogRecord does)
		dst := pcommon.NewMap()
		_ = otelmap.FromMapstr(dst, event.Fields)
	}
}
