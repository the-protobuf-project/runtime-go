// Two sources, one dispatcher, two kinds of sink.

import { DATA, MESSAGING } from "../../../docs/assets/kit/diagram.ts";
import { flow } from "../../../docs/assets/layout.ts";

export default flow("The dispatcher reads changed records and the outbox, writes a delivery for each webhook, and hands events to the sinks in order.", {
  nodes: {
    write: [0, 1, "service write", ["AppendOutbox in", "the same tx"]],
    records: [1, 0, "records", "", DATA],
    table: [1, 1, "<table>_outbox", "", DATA],
    feed: [2, 0, "Feed", ["update_time", "cursor"]],
    outbox: [2, 1, "Outbox", ["claim by", "(table, shard)"]],
    dispatcher: [3, 0.5, "Dispatcher.Round"],
    store: [4, 0, "Store", ["CreateDelivery", "per webhook"], DATA],
    sink: [4, 1, "StreamSink", ["Sink.Deliver, in order", "per partition key"]],
    webhooks: [5, 0, "webhooks", ["claim, POST, retry", "30 s to 6 h"]],
    broker: [5, 1, "broker", ["streams.Publisher,", "id = event id"], MESSAGING],
  },
  edges: [
    ["write", "table"],
    ["records", "feed"],
    ["table", "outbox"],
    ["feed", "dispatcher"],
    ["outbox", "dispatcher"],
    ["dispatcher", "store"],
    ["dispatcher", "sink"],
    ["store", "webhooks"],
    ["sink", "broker"],
    ["outbox", "table", "published_at once every sink has it", { via: "bottom", dash: true }],
  ],
});
