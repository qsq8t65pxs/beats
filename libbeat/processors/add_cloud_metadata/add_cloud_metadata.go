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

package add_cloud_metadata

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/elastic/beats/v7/libbeat/beat"
	"github.com/elastic/beats/v7/libbeat/otel/otelmap"
	"github.com/elastic/beats/v7/libbeat/processors"
	jsprocessor "github.com/elastic/beats/v7/libbeat/processors/script/javascript/module/processor/registry"
	cfg "github.com/elastic/elastic-agent-libs/config"
	"github.com/elastic/elastic-agent-libs/logp"
	"github.com/elastic/elastic-agent-libs/mapstr"
	"github.com/elastic/elastic-agent-libs/transport/tlscommon"
)

const (
	// metadataHost is the IP that each of the cloud providers supported here
	// use for their metadata service.
	metadataHost = "169.254.169.254"
)

// init registers the add_cloud_metadata processor.
func init() {
	processors.RegisterPlugin("add_cloud_metadata", New)
	jsprocessor.RegisterPlugin("AddCloudMetadata", New)
}

type addCloudMetadata struct {
	baseCtx       context.Context
	baseCtxCancel context.CancelFunc
	initOnce      sync.Once
	initData      *initData
	initDone      chan struct{}
	metadata      mapstr.M
	logger        *logp.Logger

	// pdataCache holds a pre-converted pcommon.Map of the cloud metadata so
	// that EnrichPdataMap can copy fields with no mapstr.M translation in the
	// hot path. It is built lazily from metadata after init() completes.
	pdataCacheMu  sync.Mutex
	pdataCache    pcommon.Map
	pdataCacheSet bool
}

type initData struct {
	fetchers  []metadataFetcher
	timeout   time.Duration
	tlsConfig *tlscommon.TLSConfig
	overwrite bool
}

// New constructs a new add_cloud_metadata processor.
func New(c *cfg.C, log *logp.Logger) (beat.Processor, error) {
	config := defaultConfig()
	if err := c.Unpack(&config); err != nil {
		return nil, fmt.Errorf("failed to unpack add_cloud_metadata config: %w", err)
	}

	tlsConfig, err := tlscommon.LoadTLSConfig(config.TLS, log)
	if err != nil {
		return nil, fmt.Errorf("TLS configuration load: %w", err)
	}

	initProviders := selectProviders(config.Providers, cloudMetaProviders)
	fetchers, err := setupFetchers(initProviders, c, log)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &addCloudMetadata{
		initData: &initData{
			fetchers:  fetchers,
			timeout:   config.Timeout,
			tlsConfig: tlsConfig,
			overwrite: config.Overwrite,
		},
		initDone:      make(chan struct{}),
		logger:        log.Named("add_cloud_metadata"),
		baseCtx:       ctx,
		baseCtxCancel: cancel,
	}

	go p.init()
	return p, nil
}

func (r result) String() string {
	return fmt.Sprintf("result=[provider:%v, error=%v, metadata=%v]",
		r.provider, r.err, r.metadata)
}

func (p *addCloudMetadata) init() {
	p.initOnce.Do(func() { // fetch metadata only once
		defer close(p.initDone) // signal that init() completed
		result := p.fetchMetadata(p.baseCtx)
		if result == nil {
			p.logger.Info("add_cloud_metadata: hosting provider type not detected.")
			return
		}
		p.metadata = result.metadata
		p.logger.Infof("add_cloud_metadata: hosting provider type detected as %v, metadata=%v",
			result.provider, result.metadata.String())
	})
}

func (p *addCloudMetadata) getMeta() mapstr.M {
	p.init()
	return p.metadata.Clone()
}

func (p *addCloudMetadata) Run(event *beat.Event) (*beat.Event, error) {
	meta := p.getMeta()
	if len(meta) == 0 {
		return event, nil
	}

	err := p.addMeta(event, meta)
	if err != nil {
		return nil, err
	}
	return event, err
}

func (p *addCloudMetadata) String() string {
	metadataStr := "<uninitialized>"
	select {
	case <-p.initDone:
		// init() completed
		metadataStr = p.getMeta().String()
	default:
	}
	return "add_cloud_metadata=" + metadataStr
}

func (p *addCloudMetadata) Close() error {
	p.baseCtxCancel()
	p.initOnce.Do(func() {})
	return nil
}

// EnrichPdataMap implements processors.PdataEnricher. It copies the cached
// cloud enrichment fields directly into dst using pdata-to-pdata value copies
// with no intermediate mapstr.M or Go map allocation in the hot path.
//
// When overwrite=false (the default) only keys absent from dst are written,
// tested cheaply via keyExists without deserialising dst.
func (p *addCloudMetadata) EnrichPdataMap(dst pcommon.Map, keyExists func(key string) bool) (bool, error) {
	meta, err := p.getPdataCache()
	if err != nil {
		return true, err
	}
	if meta.Len() == 0 {
		return true, nil
	}
	overwrite := p.initData.overwrite
	// Pure pdata-to-pdata copy: no mapstr.M, no type assertions.
	meta.Range(func(k string, v pcommon.Value) bool {
		if overwrite || !keyExists(k) {
			v.CopyTo(dst.PutEmpty(k))
		}
		return true
	})
	return true, nil
}

// getPdataCache returns the cloud metadata as a pcommon.Map, converting from
// the internal mapstr.M exactly once (cold path) and caching the result for
// all subsequent hot-path calls.
func (p *addCloudMetadata) getPdataCache() (pcommon.Map, error) {
	p.pdataCacheMu.Lock()
	defer p.pdataCacheMu.Unlock()
	if p.pdataCacheSet {
		return p.pdataCache, nil
	}
	meta := p.getMeta()
	if len(meta) == 0 {
		p.pdataCacheSet = true
		p.pdataCache = pcommon.NewMap()
		return p.pdataCache, nil
	}
	newMap := pcommon.NewMap()
	if err := otelmap.FromMapstr(newMap, meta); err != nil {
		return pcommon.Map{}, fmt.Errorf("converting cloud metadata to pdata: %w", err)
	}
	p.pdataCache = newMap
	p.pdataCacheSet = true
	return p.pdataCache, nil
}

func (p *addCloudMetadata) addMeta(event *beat.Event, meta mapstr.M) error {
	for key, metaVal := range meta {
		// If key exists in event already and overwrite flag is set to false, this processor will not overwrite the
		// meta fields. For example aws module writes cloud.instance.* to events already, with overwrite=false,
		// add_cloud_metadata should not overwrite these fields with new values.
		if !p.initData.overwrite {
			v, _ := event.GetValue(key)
			if v != nil {
				continue
			}
		}
		_, err := event.PutValue(key, metaVal)
		if err != nil {
			return err
		}
	}
	return nil
}
