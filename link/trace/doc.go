// Package trace holds the call tracing of one Link: the events that the engine
// gives a hook, the mask that chooses which groups it gets, the recorder that
// folds them into one record for each call, and the join of the records of the
// two ends of a call. It imports only the standard library, so the core and
// the adapters can share it without a dependency (docs/tracing-hooks.md of the
// link repository, section 3).
//
// One stream of typed events comes out of one hook, set with link.WithTrace:
//
//	rec := trace.NewRecorder(1000, nil)
//	l, _ := udp.Connect(ctx, addr, link.NewConfig(link.WithTrace(rec, trace.DefaultMask)))
//	// ... calls ...
//	for _, r := range rec.Finished() { fmt.Println(r.Status(), r.Moments) }
//
// Nothing here puts a payload byte, a key or a topic text in an event: sizes
// and numbers only. The numbers of the codes and the meaning of the fields are
// those of docs/tracing-events.md and of the Kotlin runtime, so that the
// records of two ends written in two languages join by the same keys: the
// caller's nonce and the call id.
package trace
