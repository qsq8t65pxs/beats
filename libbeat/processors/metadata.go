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

package processors

import "go.opentelemetry.io/collector/pdata/pcommon"

// PdataEnricher is an optional interface that a beat.Processor may implement
// to enrich a pcommon.Map directly using native pdata operations. Implementations
// keep their enrichment data cached as a pcommon.Map internally so that the
// hot path per log record involves only pdata-to-pdata value copies with no
// intermediate mapstr.M or Go map allocation.
//
// keyExists is called to test whether a given top-level key already exists in
// dst. Implementations that conditionally skip existing fields (e.g.
// overwrite=false) should consult keyExists; others may ignore it.
//
// EnrichPdataMap returns (false, nil) to signal that the processor cannot
// produce enrichment without deeper inspection of the existing dst content
// (for example replace_fields=false in add_host_metadata). In that case the
// caller must fall back to the standard beat.Event processing path.
type PdataEnricher interface {
	EnrichPdataMap(dst pcommon.Map, keyExists func(key string) bool) (ok bool, err error)
}
