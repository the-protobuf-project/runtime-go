// Unpaced batch, plaintext, msg/s.

import { bars } from "../../../docs/assets/chart.ts";

export default bars(
  "Unpaced batch, plaintext, msg/s: the rate of each transport. Kafka is fastest.",
  "Unpaced batch, plaintext, msg/s",
  [
    ["ZeroMQ", 648389],
    ["NATS core", 1206698],
    ["NATS JetStream", 130254],
    ["Redis pub/sub", 732590],
    ["Redis Streams", 544402],
    ["Kafka", 1497463],
    ["RabbitMQ", 99037],
    ["MQTT", 110819],
    ["OPC UA client/server", 14672],
    ["OPC UA PubSub", 424234],
  ],
);
