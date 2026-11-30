package memory

import (
	"context"
	"fmt"

	"github.com/the-protobuf-project/runtime-go/cache"
	"github.com/the-protobuf-project/runtime-go/cache/core"
)

// Backend is the name a cache built here reports.
const Backend = "memory"

// New returns an empty in-process cache.
func New(cfg cache.Config) cache.Provider {
	return &provider{driver: newDriver(), cfg: cfg}
}

type provider struct {
	driver *driver
	cfg    cache.Config
}

var _ cache.Provider = (*provider)(nil)

func (p *provider) Backend() string { return Backend }

// SetDatabase selects a named database: a key segment, as on every backend.
func (p *provider) SetDatabase(_ context.Context, name string) (*cache.DB, error) {
	if err := core.CheckNamespace(name); err != nil {
		return nil, fmt.Errorf("memory: %w", err)
	}
	if err := core.CheckKnown(name, p.cfg.Databases); err != nil {
		return nil, fmt.Errorf("memory: %w", err)
	}
	return core.Build(p.driver, p.spec(name, 0, false)), nil
}

// SelectIndex selects a database by index. A map has no databases of its own,
// so the index becomes a key segment.
func (p *provider) SelectIndex(_ context.Context, index int) (*cache.DB, error) {
	if index < 0 {
		return nil, fmt.Errorf("memory: database index cannot be negative, got %d", index)
	}
	return core.Build(p.driver, p.spec("", index, true)), nil
}

// DropDatabase deletes every key of a named database and reports how many
// went.
func (p *provider) DropDatabase(ctx context.Context, name string) (int, error) {
	if err := core.CheckNamespace(name); err != nil {
		return 0, fmt.Errorf("memory: %w", err)
	}
	head := core.NewKeyspace(p.cfg.Prefix, name, 0, false).Head()
	n, err := core.Drop(ctx, p.driver, head)
	if err != nil {
		return n, fmt.Errorf("memory: cannot drop %q: %w", name, err)
	}
	return n, nil
}

func (p *provider) spec(name string, index int, embed bool) core.Spec {
	return core.Spec{
		Prefix:       p.cfg.Prefix,
		Namespace:    name,
		Database:     index,
		EmbedDB:      embed,
		DefaultTTL:   p.cfg.DefaultTTL,
		DefaultStale: p.cfg.DefaultStale,
		Concurrency:  p.cfg.Concurrency,
		RequireTTL:   p.cfg.RequireTTL,
	}
}
