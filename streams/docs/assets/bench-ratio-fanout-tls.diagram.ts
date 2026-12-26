// Go / Rust, unpaced fanout, tls, production durability.

import { bars } from "../../../docs/assets/chart.ts";

export default bars(
  "Go / Rust, unpaced fanout, tls, production durability: how many times the rate of Rust that Go reaches, for each transport.",
  "Go / Rust, unpaced fanout, tls, production durability. The dashed line is 1: the same rate",
  [
    ["NATS core", 0.62],
    ["NATS JetStream", 0.89],
    ["Redis pub/sub", 1.62],
    ["Redis Streams", 0.69],
    ["Kafka", 3.28],
    ["RabbitMQ", 0.74],
    ["MQTT", 0.94],
    ["OPC UA client/server", 0.97],
    ["OPC UA PubSub", 0.47],
  ],
  { mark: 1, format: (value) => value.toFixed(2) },
);
