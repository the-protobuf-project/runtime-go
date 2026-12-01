# Events

Change-feed webhooks. A dispatcher reads a service's changes from its records,
ordered by `update_time` from a stored cursor, records one delivery per webhook
and change, and POSTs each as a signed [CloudEvent](https://cloudevents.io)
until the endpoint accepts it or attempts run out.

Nothing that writes a record knows webhooks exist, and no change is lost
between a write and its announcement: a record's `update_time` and `etag` are
the change log, and a soft delete (AIP-164) is a change like any other.

## Installation

```bash
go get github.com/the-protobuf-project/runtime-go/events
```

## Usage

The service supplies two things: a `Feed` per kind of record, and a `Store`
for webhooks, deliveries and cursors.

```go
feed := events.NewFeed(events.FeedSpec[*orderpb.Order]{
    ID:       "orders",                    // names the cursor; keep it stable
    ReadMask: []string{"name", "etag", "create_time", "update_time", "state"},
    List: func(ctx context.Context, q events.Query) ([]*orderpb.Order, string, error) {
        return orders.List(ctx, toListInput(q)) // filter, order, mask, show_deleted
    },
    Change: func(o *orderpb.Order) events.Change {
        return events.Change{
            Type:  "shop.order." + strings.ToLower(strings.TrimPrefix(o.GetState().String(), "STATE_")),
            Time:  o.GetUpdateTime().AsTime(),
            Scope: o.GetStore(), // matched against Webhook.Scope; "" for none
        }
    },
    Data: func(o *orderpb.Order) ([]byte, error) { return protojson.Marshal(o) },
})

sealer, _ := events.NewSealer(cfg.SecretKey, cfg.PreviousSecretKeys)
d := events.NewDispatcher(store, []events.Feed{feed}, events.Options{
    Source:       "//shop.example.com",
    UserAgent:    "shop-webhooks/1.0",
    MetricPrefix: "shop.webhook",
    Sealer:       sealer,
    Meter:        meter,
})
d.Start(ctx, 5*time.Second, func(err error) { log.Error("webhooks", "error", err) })
```

A record with no state of its own reports its lifecycle:
`events.Lifecycle(create, update, delete)` is `created`, `updated`, `deleted`,
or `""` -- a write to an already-deleted record, sent to nobody.

When a webhook is created, the API layer checks its endpoint and mints its
secret:

```go
if err := events.CheckEndpoint(uri, events.EndpointPolicy{}); err != nil { ... } // *EndpointError{Reason, What, Fix}
secret, _ := events.NewSecret()   // "whsec_...", returned to the caller once
sealed, _ := sealer.Seal(secret)  // what the store keeps
```

## Watching changes in process

A `Watch` pushes the names of the records this process writes to the
subscribers watching them, with no store: the business logic of a
server-streaming `WatchTasks` that a browser holds open. It is a
`repox.ChangeObserver`, registered on the connection the repositories are
built from (`repox.Conn.Changes`, or the generated app shell's
`Connection.Observe`). protoc-gen-service generates `<Resource>Watch(repo)`
for every resource with `(service.v1.event)`.

```go
watch := events.NewWatch(events.WatchSpec[*taskpb.Task]{
    Pattern:  "tasks/*",           // one "*" per name segment
    Get:      tasks.Get,           // re-reads by name
    NotFound: repox.IsNotFound,    // a hard delete or a purge
    Buffer:   64,                  // per subscriber
})
conn.Observe(watch)

func (s *server) WatchTasks(req *taskpb.WatchTasksRequest, stream grpc.ServerStreamingServer[taskpb.WatchTasksResponse]) error {
    ctx := stream.Context()
    names, overflowed, cancel := watch.Subscribe(ctx) // 1. subscribe
    defer cancel()
    if err := s.sendSnapshot(ctx, stream); err != nil { // 2. then the snapshot
        return err
    }
    for name := range names {                         // 3. then the changes
        if overflowed() {                             // names were dropped:
            return status.Error(codes.Unavailable, "watch fell behind; subscribe again")
        }
        u, err := watch.Read(ctx, name)               // what is stored, not what was attempted
        if err != nil {
            return err
        }
        if err := stream.Send(toResponse(u)); err != nil { // u.Deleted for a delete
            return err
        }
    }
    return ctx.Err()
}
```

- **Subscribe, then snapshot.** A write that commits while the snapshot is read
  is delivered too, at worst twice; the other order could miss it.
- **Re-read by name.** A name is reported after every commit, including one
  that failed, so `Read` reads what is stored: a stream never sends a write
  that did not land. A delete reads as `Deleted`, with the record for a soft
  delete and without it for a hard one.
- **Bounded queues.** `Changed` runs on the writer's goroutine and never
  blocks it. A full queue drops the name and `overflowed()` reports it once,
  on a check after some later receive. End the stream then: the client
  resubscribes and replaces its state with the new snapshot. Resending a
  snapshot on the open stream works only if the client knows it replaces what
  it holds, since a list of live records cannot report a delete it missed.
- **One process only.** A `Watch` hears the writes made through this process's
  connection, not another replica's nor SQL run beside the repositories. A
  service run as several replicas needs a poll of `update_time` to catch up on
  the others' writes; that catch-up is not part of this package yet. The
  `Dispatcher` reads the records themselves and has no such limit.

## Outboxes and brokers

A resource written with protoc-gen-store's transactional outbox
(`(store.v1.table).outbox`) is sent from its `<table>_outbox` instead of a
feed. The writer appends the event in its own transaction, after the
aggregate's row:

```go
err := db.Transaction(func(tx *gorm.DB) error {
    if err := tx.Create(&order).Error; err != nil {
        return err
    }
    _, err := events.AppendOutbox(ctx, tx.Statement.ConnPool, "shop.orders_outbox", events.OutboxEntry{
        AggregateID: order.ID, Type: orderv1svc.OrderCreatedEvent, Payload: payload,
    })
    return err
})
```

The dispatcher drains it, and with a `Sink` publishes every change to a broker
as well as to webhooks:

```go
orders, _ := events.PostgresOutbox(sqlDB, "shop.orders_outbox")
sink, _ := stream.NewSink(ctx, provider, "orders", []string{
    orderv1svc.OrderCreatedEvent, orderv1svc.OrderPaidEvent,   // checked against the stream's subjects
}, stream.Options{Meter: meter})

d := events.NewDispatcher(store, feeds, events.Options{
    Source:   "//shop.example.com",
    Outboxes: []*events.Outbox{events.NewOutbox(orders, events.OutboxSpec{Name: "shop.orders", Shards: 4})},
    Sink:     sink,
})
```

`stream` is `github.com/the-protobuf-project/runtime-go/events/stream`, a
module of its own so `events` imports no broker code. A message's subject is
its event type (`stream.Options.Subject` maps it elsewhere), its id the event
id, its partition key the aggregate, its payload the CloudEvent, and its
headers the CloudEvent attributes (`ce-id`, `ce-type`, ...).

A resource is sent from a feed or an outbox, never both: both would send two
events, under two ids, for one write.

## Telemetry

Set `Options.Tracer`, `Options.Logger` and `Options.Meter` and a round is one
trace, every step an operation of component `events`:

```
events.round
  events.dispatch_feed   one per feed
  events.drain           one per outbox shard
    events.sink          the batch handed to the Sink
  events.send            the deliveries due
    events.deliver       one per delivery: the POST, a client span
```

Each delivery's POST carries its trace in a `traceparent` header, so a receiver
that continues it sees the delivery as its parent. The status code and the state
the delivery was left in are span attributes. Every step is a share of
`runtime.operation.count` and `runtime.operation.duration`, besides the delivery
metrics under `Options.MetricPrefix`.

## Guarantees

| | |
| --- | --- |
| Late commits | Each round rereads `Lag` (30 s) before the cursor; a seen-set stops a reread recording twice; an idle cursor settles and stops rereading. |
| New webhooks | A round takes changes only up to its read of the webhooks, less `HookSettle` (1 s). |
| Several servers | A delivery's name is derived from (webhook, event), so a change recorded twice collides; a delivery is claimed, etag-guarded, before it is sent. |
| Superseded versions | A change whose record moved on before it was fetched is left to the read of its new version. |
| Retries | 30 s, doubling to 6 h; `FAILED` after `MaxAttempts` (8) or when the webhook was deleted; a paused webhook's deliveries wait. |
| Signing | [Standard Webhooks](https://www.standardwebhooks.com): `webhook-id`, `webhook-timestamp`, `webhook-signature: v1,<base64 HMAC-SHA256>`; after a rotation the previous secret signs too for `RotationGrace` (24 h). `Verify` checks one as a receiver would. |
| Secrets at rest | `Sealer`: AES-256-GCM, `enc:v1:<key id>:...`, current key plus the keys it replaced; unsealed values are read as they are. |
| SSRF | The default client connects only to public addresses (checked on the address DNS returned), follows no redirects, uses no proxy. |
| Retention | Finished deliveries are pruned after `Retention` (30 days). |
| Metrics | `<prefix>.attempts{outcome=succeeded\|retrying\|failed}`, `<prefix>.delivery_lag` (s); for an outbox also `outbox.claims{result=claimed\|contended\|empty}`, and for the stream sink `stream.attempts` with `dead_lettered`. |
| Outbox: one identity | The row's ULID is the CloudEvent id, the broker message id, the `webhook-id` header and the delivery's name, so every consumer dedups on one key. |
| Outbox: every event, once committed | The row is written in the writer's transaction: a rollback sends nothing. A row is marked published only once every webhook has it recorded and the broker has acknowledged it; a crash in between sends it again under the same id. |
| Outbox: several servers | Each shard (by aggregate) is drained by one server at a time, under a PostgreSQL advisory lock; rows are read oldest first, `FOR UPDATE`. |
| Outbox: order | An aggregate's events are published in the order written, each acknowledged before the next; a failure holds back that aggregate's later events, and the shard retries after 1 s, doubling to 1 min, without limit. |
| Outbox: undeliverable | An event the broker refuses for good stalls its aggregate, loudly, until fixed; `stream.Options.DeadLetter` sends it to a subject instead. |
| Outbox: retention | Published rows are pruned after `OutboxSpec.Retention` (7 days). |

## Store

`Store` implementations wrap their backend's errors in `events.ErrNotFound`,
`ErrAlreadyExists` and `ErrConflict`. `UpdateDelivery` and `UpdateCursor` must
be guarded by the record's etag: that is what makes claims and cursor moves
safe across servers.

`OutboxClaimer` is separate from `Store`: an outbox needs nothing a `Store`
keeps, and a `Store` built before outboxes existed still satisfies it.
`PostgresOutbox` is the claimer for protoc-gen-store's tables; the SQL it runs
is part of the contract runtime-rs ports, in
[docs/design/outbox-and-streams.md](docs/design/outbox-and-streams.md).

```bash
docker compose -p tpp-events-live -f docker/compose.postgres.yaml up -d --wait
go test -race -tags live ./... -run Live
docker compose -p tpp-events-live -f docker/compose.postgres.yaml down -v
```
