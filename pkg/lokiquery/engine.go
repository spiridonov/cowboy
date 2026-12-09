// Package lokiquery is the query side of the gateway: Loki's own query frontend and querier, over Cowboy. The frontend splits a query by time
// and shards it by stream, the querier runs Loki's LogQL engine, and what the engine reads comes from a store that is Cowboy's Indexer (for the
// chunks a query needs), the bucket (for the chunks) and the Ingesters (for the lines that are not in chunks yet). Nothing of Loki is
// changed or copied: the packages are imported, and Cowboy fits the interfaces they read through (DESIGN.md, 5.8).
package lokiquery

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/go-kit/log"
	"github.com/gorilla/mux"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/middleware"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	yaml "go.yaml.in/yaml/v4"

	"github.com/grafana/loki/v3/pkg/compactor/deletion"
	"github.com/grafana/loki/v3/pkg/compactor/deletion/deletionproto"
	"github.com/grafana/loki/v3/pkg/querier"
	"github.com/grafana/loki/v3/pkg/querier/queryrange"
	"github.com/grafana/loki/v3/pkg/storage/config"
	"github.com/grafana/loki/v3/pkg/util/constants"
	"github.com/grafana/loki/v3/pkg/util/httpreq"
	serverutil "github.com/grafana/loki/v3/pkg/util/server"
	"github.com/grafana/loki/v3/pkg/validation"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/objstore"
)

// DefaultTenant is the tenant of a request that names none, as with Loki's authentication turned off.
const DefaultTenant = "fake"

// Config is the configuration of the query side of the gateway: Loki's own, with Loki's defaults, but for what Cowboy does another way.
type Config struct {
	Store StoreConfig `yaml:"store"`
	// Querier is Loki's querier configuration (the engine's options, the concurrency).
	Querier querier.Config `yaml:"querier"`
	// Frontend is the configuration of Loki's query frontend, which splits and shards a query and merges what the parts answer.
	Frontend queryrange.Config `yaml:"query_range"`
	// Limits are Loki's per-tenant limits: how a query is split, how many parts run at once, how many bytes a shard has.
	Limits validation.Limits `yaml:"limits_config"`
}

// LoadConfig is DefaultConfig with what the YAML file sets over it. The file has the sections of Loki's own configuration file that matter
// here (querier, query_range, limits_config) with their names and keys, and a section store for what Cowboy adds. A key that is not known is
// an error.
func LoadConfig(path string) (Config, error) {
	c := DefaultConfig()
	b, err := os.ReadFile(path)
	if err != nil {
		return c, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil && !errors.Is(err, io.EOF) { // a file of comments only is an empty document
		return c, fmt.Errorf("lokiquery: %s: %w", path, err)
	}
	return c, nil
}

// DefaultConfig is Loki's defaults, which is what Loki runs with when nothing is set. The differences are the ones the design makes: there are
// no results caches (a cache is a service of its own, and the first thing to add when the load wants one), and the querier asks the store only,
// the Ingesters being part of the store (Store).
func DefaultConfig() Config {
	var c Config
	flagext.DefaultValues(&c.Querier, &c.Frontend, &c.Limits)
	c.Querier.QueryStoreOnly = true
	c.Querier.QueryIngestersWithin = 0
	c.Frontend.CacheResults = false
	c.Frontend.CacheIndexStatsResults = false
	c.Frontend.CacheVolumeResults = false
	c.Frontend.CacheInstantMetricResults = false
	c.Frontend.CacheSeriesResults = false
	c.Frontend.CacheLabelResults = false
	return c
}

// schemaConfig is the schema that Loki's query frontend reads to know what the index can do: a TSDB index of schema 13, which is the one
// that shards queries by a range of stream fingerprints, as the Indexer does.
func schemaConfig() (config.SchemaConfig, error) {
	s := config.SchemaConfig{Configs: []config.PeriodConfig{{
		From:       config.DayTime{Time: model.Earliest},
		IndexType:  "tsdb",
		ObjectType: "filesystem",
		Schema:     "v13",
		IndexTables: config.IndexPeriodicTableConfig{
			PathPrefix:          "index/",
			PeriodicTableConfig: config.PeriodicTableConfig{Prefix: "index_", Period: 24 * time.Hour},
		},
	}}}
	// the version is memoized on first use, which is a write: done here, before the queries run in parallel
	for i := range s.Configs {
		if _, err := s.Configs[i].VersionAsInt(); err != nil {
			return s, err
		}
	}
	return s, nil
}

// Engine is the query side: an HTTP handler for Loki's query API.
type Engine struct {
	handler http.Handler
	stopper queryrange.Stopper
	store   *Store
}

// ingesterQueryOptions is what the query frontend asks of the querier's configuration.
type ingesterQueryOptions struct{ querier.Config }

func (i ingesterQueryOptions) QueryStoreOnly() bool { return i.Config.QueryStoreOnly }
func (i ingesterQueryOptions) QueryIngestersWithin() time.Duration {
	return i.Config.QueryIngestersWithin
}

// noDeletes is a deletion.DeleteGetter with no delete requests: Cowboy has no deletes yet.
type noDeletes struct{}

func (noDeletes) GetAllDeleteRequestsForUser(context.Context, string, bool, *deletion.TimeRange) ([]deletionproto.DeleteRequest, error) {
	return nil, nil
}

// NewEngine builds the query side over the Indexer, the bucket and the Ingesters.
func NewEngine(cfg Config, bucket objstore.Bucket, idx coreapis.IndexerClientApi, recent RecentSource, logger log.Logger, reg prometheus.Registerer) (*Engine, error) {
	overrides, err := validation.NewOverrides(cfg.Limits, nil)
	if err != nil {
		return nil, err
	}
	store, err := NewStore(cfg.Store, bucket, idx, recent, overrides, logger)
	if err != nil {
		return nil, err
	}
	// The querier of Loki asks its ingesters and its store, and merges them. Cowboy's store has the Ingesters in it, merged in the order that
	// makes a flush safe, so the querier asks the store only.
	qcfg := cfg.Querier
	qcfg.QueryStoreOnly = true
	q, err := querier.New(qcfg, store, nil, nil, overrides, noDeletes{}, logger, nil, 0, 0)
	if err != nil {
		return nil, err
	}
	api := querier.NewQuerierAPI(qcfg, q, overrides, logger)
	schema, err := schemaConfig()
	if err != nil {
		return nil, err
	}
	if reg == nil {
		reg = prometheus.NewRegistry()
	}
	frontend, stopper, err := queryrange.NewMiddleware(cfg.Frontend, qcfg.Engine, ingesterQueryOptions{qcfg}, logger, overrides, schema, nil, false, reg, "loki")
	if err != nil {
		return nil, err
	}
	// the frontend's middleware runs in this process, on top of the querier's handler: no scheduler, queue or worker in between
	serialized := queryrange.NewSerializeHTTPHandler(frontend.Wrap(querier.NewQuerierHandler(api)), queryrange.DefaultCodec)
	wrapped := middleware.Merge(
		httpreq.ExtractQueryTagsMiddleware(),
		httpreq.PropagateAllHeadersMiddleware(httpreq.AuthorizationHeader),
		serverutil.RecoveryHTTPMiddleware,
		middleware.Func(tenantMiddleware),
		queryrange.StatsHTTPMiddleware,
		serverutil.NewPrepopulateMiddleware(),
	).Wrap(serialized)

	r := mux.NewRouter()
	for _, p := range []string{
		constants.PathLokiQueryRange, constants.PathLokiQuery, constants.PathLokiLabel, constants.PathLokiLabels, constants.PathLokiLabelNameValues,
		constants.PathLokiSeries, constants.PathLokiIndexStats, constants.PathLokiIndexShards, constants.PathLokiIndexVolume,
		constants.PathLokiIndexVolumeRange, constants.PathLokiDetectedLabels, constants.PathLokiDetectedFields, constants.PathLokiDetectedFieldNameValues,
		constants.PathLokiPatterns, constants.PathPromQuery, constants.PathPromLabel, constants.PathPromLabelNameValues, constants.PathPromSeries,
	} {
		r.Path(p).Methods(http.MethodGet, http.MethodPost).Handler(wrapped)
	}
	return &Engine{handler: r, stopper: stopper, store: store}, nil
}

// Handler is the HTTP handler of the query API of Loki.
func (e *Engine) Handler() http.Handler { return e.handler }

// Stop releases what the query frontend holds.
func (e *Engine) Stop() {
	if e.stopper != nil {
		e.stopper.Stop()
	}
	e.store.Stop()
}

// tenantMiddleware puts the tenant of the request, from X-Scope-OrgID, in its context, where Loki reads it; a request that names none is the
// default tenant's.
func tenantMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimSpace(r.Header.Get("X-Scope-OrgID"))
		if id == "" {
			id = DefaultTenant
			r.Header.Set("X-Scope-OrgID", id)
		}
		next.ServeHTTP(w, r.WithContext(user.InjectOrgID(r.Context(), id)))
	})
}
