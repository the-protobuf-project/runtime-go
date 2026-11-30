package memory_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/cache"
	"github.com/the-protobuf-project/runtime-go/cache/memory"
)

type robot struct {
	Name string `json:"name"`
}

func open(t *testing.T, cfg cache.Config, name string) *cache.DB {
	t.Helper()
	db, err := memory.New(cfg).SetDatabase(t.Context(), name)
	if err != nil {
		t.Fatalf("SetDatabase: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// A volatile entry is served until its lease runs out, and then is a miss.
func TestVolatileExpires(t *testing.T) {
	ctx := t.Context()
	db := open(t, cache.Config{Prefix: "test"}, "robots")
	if got := db.Backend; got != "memory" {
		t.Fatalf("Backend = %q, want memory", got)
	}
	if err := db.Volatile.Set(ctx, "r1", robot{"amr-1"}, cache.TTL(50*time.Millisecond)); err != nil {
		t.Fatalf("Set: %v", err)
	}
	var got robot
	if err := db.Volatile.Get(ctx, "r1", &got); err != nil || got.Name != "amr-1" {
		t.Fatalf("Get = %v, %v", got, err)
	}
	if ttl, err := db.Volatile.TTL(ctx, "r1"); err != nil || ttl <= 0 || ttl > 50*time.Millisecond {
		t.Fatalf("TTL = %v, %v", ttl, err)
	}
	time.Sleep(80 * time.Millisecond)
	if err := db.Volatile.Get(ctx, "r1", &got); !errors.Is(err, cache.ErrNotFound) {
		t.Fatalf("Get after expiry: %v, want ErrNotFound", err)
	}
}

// RequireTTL refuses a write that forgot its lease, as on every backend.
func TestRequireTTL(t *testing.T) {
	db := open(t, cache.Config{RequireTTL: true}, "robots")
	if err := db.Volatile.Set(t.Context(), "r1", 1); !errors.Is(err, cache.ErrNoTTL) {
		t.Fatalf("Set without a TTL: %v, want ErrNoTTL", err)
	}
}

// Documents are enumerable and updatable, which needs sets and conditional
// writes from the driver.
func TestDocumentListAndUpdate(t *testing.T) {
	ctx := t.Context()
	db := open(t, cache.Config{DefaultTTL: time.Minute}, "robots")
	id, err := db.Document.Create(ctx, robot{"amr-1"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := db.Document.Create(ctx, robot{"amr-2"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := db.Document.Update(ctx, id, robot{"amr-1b"}); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if err := db.Document.Update(ctx, "absent", robot{"x"}); !errors.Is(err, cache.ErrNotFound) {
		t.Fatalf("Update of an absent id: %v, want ErrNotFound", err)
	}
	var all []robot
	if err := db.Document.List(ctx, &all); err != nil {
		t.Fatalf("List: %v", err)
	}
	names := []string{all[0].Name, all[1].Name}
	slices.Sort(names)
	if len(all) != 2 || !slices.Equal(names, []string{"amr-1b", "amr-2"}) {
		t.Fatalf("List = %v", all)
	}
}

// Read-through runs the loader once for a hot id.
func TestAsideLoadsOnce(t *testing.T) {
	ctx := t.Context()
	db := open(t, cache.Config{DefaultTTL: time.Minute}, "robots")
	var loads atomic.Int32
	aside := db.Aside(func(_ context.Context, id string) (any, error) {
		loads.Add(1)
		return robot{id}, nil
	})
	for range 3 {
		var got robot
		if err := aside.GetOrLoad(ctx, "amr-7", &got); err != nil || got.Name != "amr-7" {
			t.Fatalf("GetOrLoad = %v, %v", got, err)
		}
	}
	if n := loads.Load(); n != 1 {
		t.Fatalf("loader ran %d times, want 1", n)
	}
}

// Names are namespaces within one provider; dropping one leaves the others.
func TestDatabasesAreNamespaces(t *testing.T) {
	ctx := t.Context()
	p := memory.New(cache.Config{Prefix: "test"})
	a, _ := p.SetDatabase(ctx, "a")
	b, _ := p.SetDatabase(ctx, "b")
	for _, db := range []*cache.DB{a, b} {
		if err := db.Volatile.Set(ctx, "k", db.Name, cache.NoExpiry()); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	if keys, err := a.Volatile.Scan(ctx, "*"); err != nil || len(keys) != 1 {
		t.Fatalf("Scan = %v, %v; want one key", keys, err)
	}
	if n, err := p.DropDatabase(ctx, "a"); err != nil || n != 1 {
		t.Fatalf("DropDatabase = %d, %v; want 1", n, err)
	}
	var got string
	if err := a.Volatile.Get(ctx, "k", &got); !errors.Is(err, cache.ErrNotFound) {
		t.Fatalf("a after drop: %v", err)
	}
	if err := b.Volatile.Get(ctx, "k", &got); err != nil || got != "b" {
		t.Fatalf("b after dropping a = %q, %v", got, err)
	}
	if _, err := memory.New(cache.Config{Databases: []string{"a"}}).SetDatabase(ctx, "c"); err == nil {
		t.Fatal("SetDatabase accepted a name outside Config.Databases")
	}
}
