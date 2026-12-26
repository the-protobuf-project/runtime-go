// Unpaced batch, tls, production durability, msg/s.

import { bars } from "../../../docs/assets/chart.ts";

export default bars(
  "Unpaced batch, tls, production durability, msg/s: the rate of each transport. Kafka is fastest.",
  "Unpaced batch, tls, production durability, msg/s",
  [
    ["NATS core", 1045607],
    ["NATS JetStream", 128522],
    ["Redis pub/sub", 701911],
    ["Redis Streams", 385114],
    ["Kafka", 1486089],
    ["RabbitMQ", 92014],
    ["MQTT", 121187],
    ["OPC UA client/server", 13380],
    ["OPC UA PubSub", 393978],
  ],
);
