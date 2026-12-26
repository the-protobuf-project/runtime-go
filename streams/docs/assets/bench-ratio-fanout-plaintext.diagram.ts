// Go / Rust, unpaced fanout, plaintext.

import { bars } from "../../../docs/assets/chart.ts";

export default bars(
  "Go / Rust, unpaced fanout, plaintext: how many times the rate of Rust that Go reaches, for each transport.",
  "Go / Rust, unpaced fanout, plaintext. The dashed line is 1: the same rate",
  [
    ["ZeroMQ", 1.01],
    ["NATS core", 0.88],
    ["NATS JetStream", 0.86],
    ["Redis pub/sub", 0.65],
    ["Redis Streams", 0.70],
    ["Kafka", 2.38],
    ["RabbitMQ", 0.77],
    ["MQTT", 0.93],
    ["OPC UA client/server", 0.98],
    ["OPC UA PubSub", 0.90],
  ],
  { mark: 1, format: (value) => value.toFixed(2) },
);
