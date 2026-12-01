// Copyright 2022 The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package collector

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/alecthomas/kingpin/v2"
	"github.com/prometheus/client_golang/prometheus"
)

type StatStatementsConfig struct {
	IncludeQuery     bool
	QueryLength      uint
	Limit            uint
	IncludeDatabases []string
	ExcludeDatabases []string
	IncludeUsers     []string
	ExcludeUsers     []string
}

func (c StatStatementsConfig) normalize() StatStatementsConfig {
	c.IncludeDatabases = normalizeList(c.IncludeDatabases)
	c.ExcludeDatabases = normalizeList(c.ExcludeDatabases)
	c.IncludeUsers = normalizeList(c.IncludeUsers)
	c.ExcludeUsers = normalizeList(c.ExcludeUsers)
	return c
}

func (c StatStatementsConfig) validate() error {
	if err := validateNoOverlap(c.IncludeDatabases, c.ExcludeDatabases, statStatementsSubsystem, "include_databases", "exclude_databases"); err != nil {
		return err
	}
	return validateNoOverlap(c.IncludeUsers, c.ExcludeUsers, statStatementsSubsystem, "include_users", "exclude_users")
}

type StatDatabaseConfig struct {
	IncludeDatabases []string
	ExcludeDatabases []string
}

func (c StatDatabaseConfig) normalize() StatDatabaseConfig {
	c.IncludeDatabases = normalizeList(c.IncludeDatabases)
	c.ExcludeDatabases = normalizeList(c.ExcludeDatabases)
	return c
}

func (c StatDatabaseConfig) validate() error {
	return validateNoOverlap(c.IncludeDatabases, c.ExcludeDatabases, statDatabaseSubsystem, "include_databases", "exclude_databases")
}

type LocksConfig struct {
	IncludeDatabases []string
	ExcludeDatabases []string
}

func (c LocksConfig) normalize() LocksConfig {
	c.IncludeDatabases = normalizeList(c.IncludeDatabases)
	c.ExcludeDatabases = normalizeList(c.ExcludeDatabases)
	return c
}

func (c LocksConfig) validate() error {
	return validateNoOverlap(c.IncludeDatabases, c.ExcludeDatabases, locksSubsystem, "include_databases", "exclude_databases")
}

var (
	factories        = make(map[string]func(collectorConfig) (Collector, error))
	collectorState   = make(map[string]*bool)
	forcedCollectors = map[string]bool{} // collectors which have been explicitly enabled or disabled
)

const (
	// Namespace for all metrics.
	namespace = "pg"

	collectorFlagPrefix = "collector."
	defaultEnabled      = true
	defaultDisabled     = false
)

var (
	scrapeDurationDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "scrape", "collector_duration_seconds"),
		"postgres_exporter: Duration of a collector scrape.",
		[]string{"collector"},
		nil,
	)
	scrapeSuccessDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "scrape", "collector_success"),
		"postgres_exporter: Whether a collector succeeded.",
		[]string{"collector"},
		nil,
	)
)

type Collector interface {
	Update(ctx context.Context, instance *instance, ch chan<- prometheus.Metric) error
}

type collectorConfig struct {
	logger           *slog.Logger
	excludeDatabases []string

	statStatementsConfig *StatStatementsConfig
	statDatabaseConfig   *StatDatabaseConfig
	locksConfig          *LocksConfig
}

func registerCollector(name string, isDefaultEnabled bool, createFunc func(collectorConfig) (Collector, error)) {
	collectorFlagAction(name)
	local := isDefaultEnabled
	collectorState[name] = &local

	// Register the create function for this collector
	factories[name] = createFunc
}

// PostgresCollector implements the prometheus.Collector interface.
type PostgresCollector struct {
	Collectors map[string]Collector
	logger     *slog.Logger

	instance          *instance
	CollectionTimeout time.Duration

	statStatementsConfig *StatStatementsConfig
	statDatabaseConfig   *StatDatabaseConfig
	locksConfig          *LocksConfig
}

type Option func(*PostgresCollector) error

// NewPostgresCollector creates a new PostgresCollector.
func NewPostgresCollector(logger *slog.Logger, excludeDatabases []string, dsn string, enabledCollectors []string, options ...Option) (*PostgresCollector, error) {
	p := &PostgresCollector{
		logger: logger,
	}
	// Apply options to customize the collector
	for _, o := range options {
		err := o(p)
		if err != nil {
			return nil, err
		}
	}

	f := make(map[string]bool)
	for _, name := range enabledCollectors {
		_, exist := collectorState[name]
		if !exist {
			return nil, fmt.Errorf("requested to enable an unknown collector: %s", name)
		}
		f[name] = true
	}
	collectors := make(map[string]Collector)
	for key, enabled := range collectorState {
		// When enabledCollectors are specified, only start those collectors (regardless of default enabled state).
		// When no enabledCollectors are specified, start all collectors that are enabled by default.
		if len(f) > 0 {
			if !f[key] {
				continue
			}
		} else if !*enabled {
			continue
		}
		collector, err := factories[key](collectorConfig{
			logger:               logger.With("collector", key),
			excludeDatabases:     excludeDatabases,
			statStatementsConfig: p.statStatementsConfig,
			statDatabaseConfig:   p.statDatabaseConfig,
			locksConfig:          p.locksConfig,
		})
		if err != nil {
			return nil, err
		}
		collectors[key] = collector
	}

	p.Collectors = collectors

	if dsn == "" {
		return nil, errors.New("empty dsn")
	}

	instance, err := newInstance(dsn)
	if err != nil {
		return nil, err
	}
	p.instance = instance

	return p, nil
}

func WithCollectionTimeout(s string) Option {
	return func(e *PostgresCollector) error {
		duration, err := time.ParseDuration(s)
		if err != nil {
			return err
		}
		if duration < 1*time.Millisecond {
			return errors.New("timeout must be greater than 1ms")
		}
		e.CollectionTimeout = duration
		return nil
	}
}

func WithStatStatementsConfig(cfg StatStatementsConfig) Option {
	return func(e *PostgresCollector) error {
		cfg := cfg.normalize()
		if err := cfg.validate(); err != nil {
			return err
		}
		e.statStatementsConfig = &cfg
		return nil
	}
}

func WithStatDatabaseConfig(cfg StatDatabaseConfig) Option {
	return func(e *PostgresCollector) error {
		cfg := cfg.normalize()
		if err := cfg.validate(); err != nil {
			return err
		}
		e.statDatabaseConfig = &cfg
		return nil
	}
}

func WithLocksConfig(cfg LocksConfig) Option {
	return func(e *PostgresCollector) error {
		cfg := cfg.normalize()
		if err := cfg.validate(); err != nil {
			return err
		}
		e.locksConfig = &cfg
		return nil
	}
}

func validateNoOverlap(include, exclude []string, collectorName, includeField, excludeField string) error {
	if len(include) == 0 || len(exclude) == 0 {
		return nil
	}
	excluded := make(map[string]struct{}, len(exclude))
	for _, item := range exclude {
		excluded[item] = struct{}{}
	}
	for _, item := range include {
		if _, ok := excluded[item]; ok {
			return fmt.Errorf("%s: %s and %s cannot both contain %q", collectorName, includeField, excludeField, item)
		}
	}
	return nil
}

// normalizeList returns a new slice with each entry trimmed and empty entries
// dropped, so blank-only input means no filter.
func normalizeList(items []string) []string {
	var normalized []string
	for _, item := range items {
		if trimmed := strings.TrimSpace(item); trimmed != "" {
			normalized = append(normalized, trimmed)
		}
	}
	return normalized
}

// splitList parses a comma-separated flag value, dropping empty entries.
func splitList(s string) []string {
	return normalizeList(strings.Split(s, ","))
}

// Describe implements the prometheus.Collector interface.
func (p PostgresCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- scrapeDurationDesc
	ch <- scrapeSuccessDesc
}

// Collect implements the prometheus.Collector interface.
func (p PostgresCollector) Collect(ch chan<- prometheus.Metric) {
	// copy the instance so that concurrent scrapes have independent instances
	inst := p.instance.copy()

	// Set up the database connection for the collector.
	err := inst.setup()
	defer inst.Close()
	if err != nil {
		p.logger.Error("Error opening connection to database", "err", err)
		return
	}
	p.collectFromConnection(inst, ch)
}

func (p PostgresCollector) collectFromConnection(inst *instance, ch chan<- prometheus.Metric) {
	// Eventually, connect this to the http scraping context
	ctx, cancel := context.WithTimeout(context.Background(), p.CollectionTimeout)
	defer cancel()

	wg := sync.WaitGroup{}
	wg.Add(len(p.Collectors))
	for name, c := range p.Collectors {
		go func(name string, c Collector) {
			execute(ctx, name, c, inst, ch, p.logger)
			wg.Done()
		}(name, c)
	}
	wg.Wait()
}

func (p *PostgresCollector) Close() error {
	return p.instance.Close()
}

func execute(ctx context.Context, name string, c Collector, instance *instance, ch chan<- prometheus.Metric, logger *slog.Logger) {
	begin := time.Now()
	err := c.Update(ctx, instance, ch)
	duration := time.Since(begin)
	var success float64

	if err != nil {
		if IsNoDataError(err) {
			logger.Debug("collector returned no data", "name", name, "duration_seconds", duration.Seconds(), "err", err)
		} else {
			logger.Error("collector failed", "name", name, "duration_seconds", duration.Seconds(), "err", err)
		}
		success = 0
	} else {
		logger.Debug("collector succeeded", "name", name, "duration_seconds", duration.Seconds())
		success = 1
	}
	ch <- prometheus.MustNewConstMetric(scrapeDurationDesc, prometheus.GaugeValue, duration.Seconds(), name)
	ch <- prometheus.MustNewConstMetric(scrapeSuccessDesc, prometheus.GaugeValue, success, name)
}

// collectorFlagAction generates a new action function for the given collector
// to track whether it has been explicitly enabled or disabled from the command line.
// A new action function is needed for each collector flag because the ParseContext
// does not contain information about which flag called the action.
// See: https://github.com/alecthomas/kingpin/issues/294
func collectorFlagAction(collector string) func(ctx *kingpin.ParseContext) error {
	return func(ctx *kingpin.ParseContext) error {
		forcedCollectors[collector] = true
		return nil
	}
}

// ErrNoData indicates the collector found no data to collect, but had no other error.
var ErrNoData = errors.New("collector returned no data")

func IsNoDataError(err error) bool {
	return err == ErrNoData
}

func Int32(m sql.NullInt32) float64 {
	mM := 0.0
	if m.Valid {
		mM = float64(m.Int32)
	}
	return mM
}
