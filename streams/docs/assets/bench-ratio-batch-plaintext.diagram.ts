// Go / Rust, unpaced batch, plaintext.

import { bars } from "../../../docs/assets/chart.ts";

export default bars(
  "Go / Rust, unpaced batch, plaintext: how many times the rate of Rust that Go reaches, for each transport.",
  "Go / Rust, unpaced batch, plaintext. The dashed line is 1: the same rate",
  [
    ["ZeroMQ", 9.30],
    ["NATS core", 0.91],
    ["NATS JetStream", 1.05],
    ["Redis pub/sub", 0.87],
    ["Redis Streams", 0.90],
    ["Kafka", 1.34],
    ["RabbitMQ", 0.58],
    ["MQTT", 0.50],
    ["OPC UA client/server", 0.95],
    ["OPC UA PubSub", 0.71],
  ],
  { mark: 1, format: (value) => value.toFixed(2) },
);
