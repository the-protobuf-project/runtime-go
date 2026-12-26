// Unpaced durable, plaintext, msg/s.

import { bars } from "../../../docs/assets/chart.ts";

export default bars(
  "Unpaced durable, plaintext, msg/s: the rate of each transport. Kafka is fastest.",
  "Unpaced durable, plaintext, msg/s",
  [
    ["NATS JetStream", 59966],
    ["Redis Streams", 123310],
    ["Kafka", 141059],
    ["RabbitMQ", 54130],
    ["MQTT", 86087],
  ],
);
