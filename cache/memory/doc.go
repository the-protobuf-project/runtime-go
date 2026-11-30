// Package memory is an in-process cache backend: a map behind the same driver
// contract as Redis, so a single-process deployment caches without a server.
//
//	c := memory.New(cache.Config{Prefix: "example", DefaultTTL: time.Minute})
//	db, err := c.SetDatabase(ctx, "orders")
//
// There is no client. The provider owns its map, and every database selected
// from one provider shares it, so two names are namespaces exactly as they are
// on Redis and [cache.Provider.DropDatabase] walks the one keyspace. Two
// providers share nothing.
//
// Every strategy works: the driver has sets, reports remaining leases, walks
// its keyspace, reads in bulk and deletes conditionally, so documents are
// enumerable, indexes resolve and read-through locks are fenced.
//
// # What it is not
//
// Entries live in this process and die with it, and a second process sees
// none of them. That is right for one instance, for tests and for a cache that
// only its own process invalidates; it is wrong for anything several replicas
// must agree on, which is what Redis is for. Swapping is the import line and
// the constructor.
//
// # Expiry
//
// An expired entry is a miss from the moment its lease ends. Its memory is
// freed when the key is next touched, or by a sweep that writes trigger once
// they number as many as the keys held, so the cost stays constant per write
// and a key never read again is still reclaimed. There is no goroutine to stop
// and nothing to close.
package memory
