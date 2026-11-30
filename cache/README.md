# Cache

Ephemeral, TTL-bound storage with a backend-agnostic contract. Four caching
strategies, implemented once, running on whichever server you point them at.

| Backend | Package | Status |
| --- | --- | --- |
| Redis | [`cache/redis`](./redis) | implemented |
| Dragonfly | [`cache/dragonfly`](./dragonfly) | implemented |
| memcached | [`cache/memcached`](./memcached) | implemented |
| Cloudflare Workers KV | [`cache/workerskv`](./workerskv) | implemented (official SDK; eventually consistent, no conditional writes) |
| In-process | [`cache/memory`](./memory) | implemented (one process, no server; nothing shared between replicas) |
| Any RESP server | [`cache/resp`](./resp) | the driver the first two are presets over |

To purge what Cloudflare's CDN has cached for a zone - by URL, tag, host or
prefix - see [`cache/cdn`](./cdn).

For durable records that never expire see [`database`](../database); for
messaging see [`streams`](../streams).

## Usage

Three steps, in this order:

```go
import (
    "github.com/the-protobuf-project/runtime-go/cache"
    "github.com/the-protobuf-project/runtime-go/cache/redis"
)

client, err := redis.NewClient(ctx, redis.Config{Address: "localhost:6379"})
defer client.Close()

c := redis.New(client, cache.Config{Prefix: "example", DefaultTTL: time.Minute})

db, err := c.SetDatabase(ctx, "orders")
defer db.Close()
```

The client comes from the provider package, so a program that caches never
imports a driver and never needs an import alias. It is also yours to keep: hand
the same client to the database and streams layers and all three share a pool.

Swapping backends is the import line and the constructor:

```go
client, _ := dragonfly.NewClient(ctx, dragonfly.Config{Address: "localhost:6380"})
c := dragonfly.New(client, cache.Config{Prefix: "example"})
```

### Choosing a database

`SetDatabase` takes a name, and the name is a namespace: it qualifies every key
the database touches and leaves the connection alone. That is the one selection
form whose meaning does not change underneath you - `orders` means the same
thing on Redis, Dragonfly and memcached, there is no registry to keep, no
allocation to race over, no ceiling, and it works on Redis Cluster, which has
only database 0.

What a name does not do is make the server enforce the boundary. Two names are
kept apart by everyone agreeing to use them; a `FLUSHDB` reaches both.
`SelectIndex` is the other trade:

```go
db, _ := c.SetDatabase(ctx, "orders")  // portable; no server support needed
db, _ := c.SelectIndex(ctx, 3)         // real SELECT, where the backend has it
```

`SelectIndex` buys server-enforced isolation and per-database `FLUSHDB`, and pays
the server's limits: Redis ships with sixteen databases, a cluster has only
database 0, and an index other than the client's means a derived client that the
returned `DB` owns and closes.

A namespace has no existence to check, so a typo would otherwise succeed and hand
back a working, empty cache. List the names a program uses and it fails at
startup instead:

```go
c := redis.New(client, cache.Config{Databases: []string{"orders", "carts"}})

db, _ := c.SetDatabase(ctx, "ordres")
// redis: database "ordres" is not one of the configured databases [orders carts]
```

`DropDatabase` deletes everything under a name. It is a cursor walk and batched
deletes, not a `FLUSHDB` - proportional to the whole keyspace, not to the
database being dropped, and not atomic. Fine for a teardown; think twice
elsewhere. memcached has no cursor and reports `ErrUnsupported`.

```go
n, err := c.DropDatabase(ctx, "orders")
```

### Expiry

`DefaultTTL` is the lease for everything; any single call overrides it:

```go
c := redis.New(client, cache.Config{DefaultTTL: time.Minute})
db, _ := c.SetDatabase(ctx, "orders")

db.Document.Create(ctx, alice)                         // 1 minute
db.Document.Create(ctx, bob, cache.TTL(24*time.Hour))  // this one, longer
```

A zero TTL means *no expiry*, which for a cache is rarely what silence was meant
to say - and for `Aside` it is a leak, since a read-through cache with no lease
keeps every id it was ever asked for. `RequireTTL` turns that silence into an
error at the first write:

```go
c := redis.New(client, cache.Config{DefaultTTL: time.Minute, RequireTTL: true})

db.Document.Create(ctx, bob, cache.TTL(0))
// cache: no expiry, and this cache requires one: Document.Create for "..."
//   pass cache.TTL(d), set Config.DefaultTTL, or state it deliberately
//   with cache.NoExpiry()
```

It targets the forgotten lease, not the deliberate one - `cache.NoExpiry()` says
an entry is meant to be permanent and is always allowed. Off by default.

## The four strategies

A `DB` is not one more cache interface - it is a set of named strategies over one
database, because storing a value you will enumerate, one you will only read back
by key, and one you want found by e-mail address are three jobs with three
different costs.

```go
db.Document    // whole encoded values, enumerable, at the cost of an index
db.Volatile    // TTL-first, no index, nothing to sweep, no enumeration
db.Indexed     // Document plus lookups by a field other than the id
db.Aside(load) // read-through over your loader
```

### Your model, not ours

There is no document or entry type. A value goes in as it is and comes back
decoded into a destination you own.

```go
type User struct {
    Name string `json:"name"`
    Age  int    `json:"age"`
}

id, err := db.Document.Create(ctx, User{Name: "Ada"}, cache.TTL(time.Minute))
// the cache names the entry; cache.ID("ada") names it yourself

var got User
err = db.Document.Get(ctx, id, &got)

ids, err := db.Document.Keys(ctx)   // live ids, sweeping expired ones
ttl, err := db.Document.TTL(ctx, id)

var all []User
err = db.Document.List(ctx, &all)
```

### Lookups by something other than the id

```go
id, _ := db.Indexed.Create(ctx, user,
    cache.TTL(time.Hour),
    cache.Index("email", user.Email),
    cache.Index("tenant", "acme"),
)

var found []User
err = db.Indexed.ByIndex(ctx, "email", "ada@example.com", &found)

n, err := db.Indexed.DeleteByIndex(ctx, "tenant", "acme")  // group invalidation
```

### Read-through, without the three usual bugs

```go
users := db.Aside(func(ctx context.Context, id string) (any, error) {
    return loadUserFromDatabase(ctx, id)
})

var u User
err := users.GetOrLoad(ctx, id, &u, cache.TTL(time.Minute), cache.Stale(time.Minute))
```

- **No stampede.** Concurrent loads of one id collapse into one execution, and no
  caller blocks past its own context - a request that gives up leaves the load
  running for the others waiting on it.
- **Absence is cached.** A loader reporting `cache.ErrNotFound` has that
  remembered, so requests for something that does not exist stop reaching it.
- **`Stale` means nobody waits.** Past its TTL but inside the stale window, an
  entry is served immediately and refreshed behind the reader. Off by default:
  serving old data is a policy, not an optimization to switch on quietly.

Use `Refresh` rather than `Invalidate` for a value you know just changed -
dropping the entry leaves a window where every reader misses at once.

## What this costs under load

The numbers that decide whether a hot key is survivable, each asserted in
[`core/contention_test.go`](./core/contention_test.go) so a regression fails the
build rather than a pager:

| | cost |
| --- | --- |
| A hit | one round trip, whatever the concurrency |
| A miss | one round trip per caller, and one load for all of them |
| A hot key going stale | served immediately, one background refresh |
| Enumeration | one bulk round trip per 256 entries, over a cursor |
| Concurrent distinct loads | capped at 2048 per database; joining one is never capped |

Past that cap `Aside` reports `cache.ErrOverloaded` rather than queueing. Loads
grow with distinct ids - a cold start, a client walking ids nobody asked for -
and one goroutine per id with no ceiling is not a slow cache but a dead process.
A caller seeing it can fall back to its own loader, shed the request, or retry.

**`Document` and `Indexed` do not shard.** Their index is a single key, so on a
cluster every write touches one node however many are in the ring, and `Keys`
and `List` are `O(entries)` whatever they do. They are built for thousands to low
millions of entries at a modest write rate. `Volatile` and `Aside` have no index,
no hot key and nothing to sweep - those are the ones that scale out.

### Typed views

```go
users := cache.For[User](db.Document)

id, _ := users.Create(ctx, u, cache.TTL(time.Minute))
u2, _ := users.Get(ctx, id)   // returns a User
all, _ := users.List(ctx)     // returns []User
```

## Middleware

```go
docs := cache.Chain(db.Document,
    cache.WithRetryMiddleware(3, 100*time.Millisecond),
    cache.WithObservabilityMiddleware(signals),
)
```

`WithObservability` traces, measures and logs every operation through the
[telemetry](../telemetry) contract, the Go twin of runtime-rs's
`cache::with_observability`: a client span named `cache.<operation>` and a share
of `runtime.operation.count` and `runtime.operation.duration`, labeled
`component`, `backend`, `operation` and `outcome`. A miss is `not_found`, which
does not fail the span. Keys and values are never recorded. An `Indexed` cache
stays `Indexed`; `WithVolatileObservability` and `WithAsideObservability` cover
the other two shapes. The older `WithLoggingMiddleware` and
`WithTelemetryMiddleware` still work.

The outermost wrapper runs first, so the order above times the whole retried
operation. `WithRetry` retries reads and deletes but **not** writes - `Create`
and `Update` are not idempotent. `ErrNotFound` is never retried.

## What a backend cannot do

Backends differ, and the differences are load-bearing. A strategy that needs a
missing capability reports `cache.ErrUnsupported` with a message naming the
backend and why - the field is never nil, because a nil field panics far from the
wiring mistake that caused it.

| | Redis / Dragonfly | memcached | Workers KV |
| --- | --- | --- | --- |
| `Document` | full | store and fetch by id only | store and fetch by id; no `Update` - no conditional write |
| `Volatile` | full | full (`Touch` is native, and cleaner than `EXPIRE XX`) | all but `Touch`; leases under 60s become 60s |
| `Indexed` | full | none - no sets to index with | none - no sets to index with |
| `Aside` | full, with a cross-process lock | full, collapsing loads per process | full, collapsing loads per process |
| `SetDatabase(name)` | a key namespace | a key namespace - identical | a key namespace - identical |
| `SelectIndex(n)` | a real database, via `SELECT` | a key namespace, `db3:` | a key namespace, `db3:` |
| `DropDatabase(name)` | cursor walk and batched deletes | none - no cursor to find its keys | prefix listing and bulk deletes |
| Enumeration cost | one pipelined round trip per 256 ids | same, via multi-get | none - no index to enumerate |

Workers KV is also eventually consistent: a write can take up to a minute to be
seen at other locations, and a key takes at most one write a second.

## Adding a backend

Implement [`core.Driver`](./core/driver.go) - eight single-key methods - plus any
of the optional capabilities in [`core/capabilities.go`](./core/capabilities.go)
your server has. Every strategy then works, because none of them is written per
backend. A RESP-speaking server needs even less: see
[`dragonfly`](./dragonfly/dragonfly.go), which is a name and two constants.

## Tests

```bash
go test -race ./...            # unit and concurrency tests, no server needed
docker compose -f docker/compose.yaml up -d
go run ./example               # all three backends
```
