# Changelog

## 0.1.0 (2026-12-05)


### Features

* add settled function to wait for operation outcomes in tests ([5b2f32e](https://github.com/the-protobuf-project/runtime-go/commit/5b2f32ef30d1b95d8ce98fdd850f955e04c1a213))
* **database:** add examples for keyvalue, sql, and timeseries storage ([94e3908](https://github.com/the-protobuf-project/runtime-go/commit/94e3908a3be0b7f1f7c7f129d8564bb544ab8cbb))
* **grpc:** add A2A and MCP support with comprehensive tests ([e3dbd49](https://github.com/the-protobuf-project/runtime-go/commit/e3dbd49df37533411f8bd299ceb3e01c1e3eb78f))
* **grpc:** add A2A and MCP support with comprehensive tests ([cee0d04](https://github.com/the-protobuf-project/runtime-go/commit/cee0d04267cab5a0b0e540693eb232d3e91e4d0d))
* implement Redis stream handler for backend-agnostic messaging ([a7a1a07](https://github.com/the-protobuf-project/runtime-go/commit/a7a1a0758c8e7a1b815b556622b7c1e069063c2f))
* introduce SetScanner interface for efficient set traversal ([0b508e5](https://github.com/the-protobuf-project/runtime-go/commit/0b508e543623d37d263fbc27b491e95eb3542f7d))
* **metrics:** introduce metrics for delivery tracking and consumer lag ([6725b19](https://github.com/the-protobuf-project/runtime-go/commit/6725b19387cacfaee0d4858fcf05a3ef52f92bad))
* **opcua:** implement float codec for non-finite values and enhance subscription handling ([db7ddb3](https://github.com/the-protobuf-project/runtime-go/commit/db7ddb344d4714a5048c2833a143029c30dcd094))
* **opcua:** implement OPC UA streams with publishing and subscribing capabilities ([d9ee055](https://github.com/the-protobuf-project/runtime-go/commit/d9ee055abca4fefce58d73def069d50b049939eb))
* **opcua:** implement OPC UA streams with publishing and subscribing… ([7d772a6](https://github.com/the-protobuf-project/runtime-go/commit/7d772a6759504605f813fcc801c9c1ab2d0e88eb))
* **rabbitmq:** enhance delivery acknowledgment and connection management ([f2348d7](https://github.com/the-protobuf-project/runtime-go/commit/f2348d761b40eb6791fa832b721157a8d0ea138f))
* **redis:** implement durable stream manager with publish and consume capabilities ([37352a6](https://github.com/the-protobuf-project/runtime-go/commit/37352a6c9661ec547ded6ea6d10f2b73027c09b6))
* **redis:** implement pub/sub stream management with Redis ([2a9ad80](https://github.com/the-protobuf-project/runtime-go/commit/2a9ad8083033357ce48a7f7dd64c3d5a138df31c))
* **redis:** implement Redis driver for proto-based resource management ([c3d204f](https://github.com/the-protobuf-project/runtime-go/commit/c3d204fd50a94e972850852f669a4eb0479c9844))
* **redis:** implement Redis driver for proto-based resource management ([79bb275](https://github.com/the-protobuf-project/runtime-go/commit/79bb275edee78b7b30b751af095c532b525559fd))
* **streams/mqtt:** reconnect, TLS, credentials and Use ([d85f7ba](https://github.com/the-protobuf-project/runtime-go/commit/d85f7ba7e46178b8cf1789b6a57f4e8fec480ba0))
* **streams/mqtt:** reconnect, TLS, credentials and Use ([93bb3ce](https://github.com/the-protobuf-project/runtime-go/commit/93bb3ce0b6968a2b53dd36d602f3cd6616e9fa50))
* **streams/rabbitmq:** reconnect, publisher confirms, TLS and Use ([57fda54](https://github.com/the-protobuf-project/runtime-go/commit/57fda54b99137b060127cd7cad1ccb0a71234c67))
* **streams/rabbitmq:** reconnect, publisher confirms, TLS and Use ([a6a90de](https://github.com/the-protobuf-project/runtime-go/commit/a6a90de880f7df0a73062a3bbff16b88da24633a))
* **streams:** add batch publish, fixing the Kafka round-trip defect ([0a76934](https://github.com/the-protobuf-project/runtime-go/commit/0a76934ba5960993eb23bd12caf258ffa27c82d0))
* **streams:** add Kafka provider, completing the capability contract ([f08e28b](https://github.com/the-protobuf-project/runtime-go/commit/f08e28bb50b42837130c8f85825b11fb3bba4ecc))
* **streams:** add MQTT 5 provider, durable without being replayable ([e545535](https://github.com/the-protobuf-project/runtime-go/commit/e545535182b1b6af5a8f0c32c0c8ab3ebcb59ce7))
* **streams:** add RabbitMQ and ZeroMQ providers ([bf05862](https://github.com/the-protobuf-project/runtime-go/commit/bf05862a1504e42f5561ae52a0f34c9f8e98f416))
* **streams:** flow control on Subscribe, and delivery metrics ([7f6c7d9](https://github.com/the-protobuf-project/runtime-go/commit/7f6c7d93da9713df151aa3cb0ef28e9967a1b3ac))
* **streams:** make the codec pluggable, with protobuf ([f13c93f](https://github.com/the-protobuf-project/runtime-go/commit/f13c93f03fe950f0a1b87019f1bb25a1131197d3))
* **streams:** NATS provider, durable Redis Streams, and a shared core ([09f9f04](https://github.com/the-protobuf-project/runtime-go/commit/09f9f04b8dfad75fc202090edfdc516c89eb4ab0))
* **telemetry:** every database, cache and streams provider observed by default ([a6e11a4](https://github.com/the-protobuf-project/runtime-go/commit/a6e11a4330350dc31a99f9229992ae03818636d8))
* **telemetry:** every database, cache and streams provider observed by default ([175f5e2](https://github.com/the-protobuf-project/runtime-go/commit/175f5e2820376783be2724430e559a72ff811128))
* **telemetry:** runtime logs at debug, with a log level the process controls ([763b958](https://github.com/the-protobuf-project/runtime-go/commit/763b958e92fca804950f18bc3e05aa5660839c81))
* **telemetry:** runtime logs at debug, with a log level the process controls ([64379ad](https://github.com/the-protobuf-project/runtime-go/commit/64379add08ec605aa2edb5458fd637e67f54fa19))
* **telemetry:** telemetry-go v1.3.3, and profiling and baggage beside metrics, traces and logs ([6c07ad6](https://github.com/the-protobuf-project/runtime-go/commit/6c07ad6891f53ed886217db09a39a5568686254e))
* **telemetry:** telemetry-go v1.3.3, and profiling and baggage for every package ([9cd74cc](https://github.com/the-protobuf-project/runtime-go/commit/9cd74ccf52a820a74ee8359c78b81a1b9b300e69))
* **zeromq:** add support for headers, improve subscription handling, and enhance error reporting ([9159c22](https://github.com/the-protobuf-project/runtime-go/commit/9159c22d651db91083be5e7de2910334accabd05))


### Bug Fixes

* **ci:** run RabbitMQ as its own user, and verify the provider ([e5415d9](https://github.com/the-protobuf-project/runtime-go/commit/e5415d9ac242e21a4c1c3a6f672a2041c02144c8))
* **mqtt:** a connection that drops before subscribing waits for the next, not fails the consumer ([e31b5e1](https://github.com/the-protobuf-project/runtime-go/commit/e31b5e1e0387a12e065a7ea96229af4ca0b4be9a))
* **mqtt:** a connection that drops before subscribing waits for the next, not fails the consumer ([c054e68](https://github.com/the-protobuf-project/runtime-go/commit/c054e68c927f863988a64143da97d4fa48a6e50b))
* **mqtt:** resolve race conditions in testBroker by using a listener directly ([341c0f4](https://github.com/the-protobuf-project/runtime-go/commit/341c0f4197680d7b5ce8a541d2c9c269f0ae42ac))
* **mqtt:** stop a taken-over consumer reconnecting, without racing autopaho ([c4aaa0a](https://github.com/the-protobuf-project/runtime-go/commit/c4aaa0af6fd97bfac28f8c90d0fb3e258b10cb63))
* **mqtt:** stop a taken-over consumer reconnecting, without racing autopaho ([b02d785](https://github.com/the-protobuf-project/runtime-go/commit/b02d7852be957efdeb7d76276ec8b237708df569))
* **tests:** unify error handling in non-finite float decoding tests ([2b05571](https://github.com/the-protobuf-project/runtime-go/commit/2b055713bba2d5872b690034dc6f5ab75d637f38))


### Performance Improvements

* **streams:** settle deliveries through an Acker, not two closures ([d34b962](https://github.com/the-protobuf-project/runtime-go/commit/d34b9621e8deba61285a7a888a7177f48b29d1c8))
