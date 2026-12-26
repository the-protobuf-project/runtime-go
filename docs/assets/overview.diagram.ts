// The hero: the plugins turn a .proto into thin code over this runtime.

import { SOURCE } from "./kit/diagram.ts";
import { flow } from "./layout.ts";

export default flow("The plugins turn a .proto into code, and the code calls runtime-go, which has a driver for each backend.", {
  nodes: {
    proto: [0, 0, ".proto", "your API", SOURCE],
    plugins: [1, 0, "protoc-gen-*", "the plugins"],
    code: [2, 0, "generated code", "names, types, specs"],
    runtime: [3, 0, "runtime-go", "interfaces and drivers"],
    backends: [4, 0, "backends", ["Postgres, MongoDB, Redis,", "Kafka, NATS, MQTT, ..."]],
  },
  edges: [["proto", "plugins"], ["plugins", "code"], ["code", "runtime"], ["runtime", "backends"]],
});
