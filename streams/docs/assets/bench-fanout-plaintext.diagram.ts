// Unpaced fanout, plaintext, msg/s.

import { bars } from "../../../docs/assets/chart.ts";

export default bars(
  "Unpaced fanout, plaintext, msg/s: the rate of each transport. ZeroMQ is fastest.",
  "Unpaced fanout, plaintext, msg/s",
  [
    ["ZeroMQ", 641451],
    ["NATS core", 395263],
    ["NATS JetStream", 83894],
    ["Redis pub/sub", 113792],
    ["Redis Streams", 148146],
    ["Kafka", 165681],
    ["RabbitMQ", 74993],
    ["MQTT", 89586],
    ["OPC UA client/server", 14723],
    ["OPC UA PubSub", 63347],
  ],
);
