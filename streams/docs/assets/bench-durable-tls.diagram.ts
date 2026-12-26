// Unpaced durable, tls, production durability, msg/s.

import { bars } from "../../../docs/assets/chart.ts";

export default bars(
  "Unpaced durable, tls, production durability, msg/s: the rate of each transport. Kafka is fastest.",
  "Unpaced durable, tls, production durability, msg/s",
  [
    ["NATS JetStream", 79285],
    ["Redis Streams", 89785],
    ["Kafka", 127349],
    ["RabbitMQ", 36818],
    ["MQTT", 66541],
  ],
);
