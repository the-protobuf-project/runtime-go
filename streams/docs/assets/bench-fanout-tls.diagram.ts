// Unpaced fanout, tls, production durability, msg/s.

import { bars } from "../../../docs/assets/chart.ts";

export default bars(
  "Unpaced fanout, tls, production durability, msg/s: the rate of each transport. NATS core is fastest.",
  "Unpaced fanout, tls, production durability, msg/s",
  [
    ["NATS core", 250892],
    ["NATS JetStream", 81644],
    ["Redis pub/sub", 122319],
    ["Redis Streams", 122890],
    ["Kafka", 174468],
    ["RabbitMQ", 69195],
    ["MQTT", 69063],
    ["OPC UA client/server", 13241],
    ["OPC UA PubSub", 38601],
  ],
);
