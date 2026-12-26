// Go / Rust, unpaced batch, tls, production durability.

import { bars } from "../../../docs/assets/chart.ts";

export default bars(
  "Go / Rust, unpaced batch, tls, production durability: how many times the rate of Rust that Go reaches, for each transport.",
  "Go / Rust, unpaced batch, tls, production durability. The dashed line is 1: the same rate",
  [
    ["NATS core", 0.71],
    ["NATS JetStream", 1.03],
    ["Redis pub/sub", 1.00],
    ["Redis Streams", 0.81],
    ["Kafka", 2.54],
    ["RabbitMQ", 0.53],
    ["MQTT", 1.09],
    ["OPC UA client/server", 0.98],
    ["OPC UA PubSub", 0.67],
  ],
  { mark: 1, format: (value) => value.toFixed(2) },
);
