# Changelog

## [0.1.2](https://github.com/the-protobuf-project/runtime-go/compare/grpc/v0.1.1...grpc/v0.1.2) (2026-12-26)


### Bug Fixes

* **deps/grpc:** bump grpc to 1.86.0, grpc-gateway to 2.35.0, quic-go to 0.67.0 and go-sdk to 1.9.1 ([#175](https://github.com/the-protobuf-project/runtime-go/issues/175)) ([616b603](https://github.com/the-protobuf-project/runtime-go/commit/616b60381db275ff0b91709abc9e02dc558ab8a4))

## [0.1.1](https://github.com/the-protobuf-project/runtime-go/compare/grpc/v0.1.0...grpc/v0.1.1) (2026-12-05)


### Bug Fixes

* **grpc:** start HTTP/3 after the gateway mux is built, and bind its UDP socket in Start ([#145](https://github.com/the-protobuf-project/runtime-go/issues/145)) ([ccde4e8](https://github.com/the-protobuf-project/runtime-go/commit/ccde4e87cca2f980dde68fb4b4ea7bee78cfe58e))

## 0.1.0 (2026-12-05)


### Features

* add validation interceptor and metrics observer for gRPC server ([40ea893](https://github.com/the-protobuf-project/runtime-go/commit/40ea893e63788c9b060264ac871841c527dda307))
* **cors:** implement CORS middleware and policy validation for HTTP listeners ([541ce4d](https://github.com/the-protobuf-project/runtime-go/commit/541ce4d35466560d2752488c09b366fa7cda89e1))
* Enhance MCP service handling and ICalendar range support ([a76d56a](https://github.com/the-protobuf-project/runtime-go/commit/a76d56a9756b1da24f7eb22836bafd0ada426f84))
* events (webhook dispatcher), grpc problem/hints/idempotency, rfc/caldav library ([26d67bc](https://github.com/the-protobuf-project/runtime-go/commit/26d67bc81588f7141a46da8e07517e16b9864644))
* **grpc:** add A2A and MCP support with comprehensive tests ([e3dbd49](https://github.com/the-protobuf-project/runtime-go/commit/e3dbd49df37533411f8bd299ceb3e01c1e3eb78f))
* **grpc:** add A2A and MCP support with comprehensive tests ([cee0d04](https://github.com/the-protobuf-project/runtime-go/commit/cee0d04267cab5a0b0e540693eb232d3e91e4d0d))
* **grpc:** Connect protocol on the HTTP port (WithConnect) — unary first ([#114](https://github.com/the-protobuf-project/runtime-go/issues/114)) ([45a5409](https://github.com/the-protobuf-project/runtime-go/commit/45a540938084c4ed90afd1696b869860bbbe9a78))
* **grpc:** Connect server, client and bidi streaming ([#115](https://github.com/the-protobuf-project/runtime-go/issues/115)) ([5597f35](https://github.com/the-protobuf-project/runtime-go/commit/5597f352634289719add11341805c4ce17ea3c96))
* **grpc:** runtime_plainbanner build tag for a stdlib-only startup banner ([c51d983](https://github.com/the-protobuf-project/runtime-go/commit/c51d9832ee209c623f959c9fc8a3fcc715a51eb3))
* **grpc:** runtime_plainbanner, a startup banner from the standard library ([105d284](https://github.com/the-protobuf-project/runtime-go/commit/105d2847063009faf7c876f5aa676a0ed0a418b8))
* **grpc:** servicex, the runtime the generated servers build on ([#105](https://github.com/the-protobuf-project/runtime-go/issues/105)) ([eb99079](https://github.com/the-protobuf-project/runtime-go/commit/eb99079319a25c5fc9b9b574af06ffd56a2c7034))
* **grpc:** WithHTTP3Certificate, and Alt-Svc on a TLS HTTP port ([10a80de](https://github.com/the-protobuf-project/runtime-go/commit/10a80def79f0defc37d8ae841862ff9eff6d9548))
* **grpc:** WithHTTP3Certificate, and Alt-Svc on a TLS HTTP port ([99c6d8d](https://github.com/the-protobuf-project/runtime-go/commit/99c6d8dfb18d72dade5c7723c4d976fc09e515d5))
* implement Redis stream handler for backend-agnostic messaging ([a7a1a07](https://github.com/the-protobuf-project/runtime-go/commit/a7a1a0758c8e7a1b815b556622b7c1e069063c2f))
* **linters:** add misspell ignore rule for cancelled status ([ed0b69c](https://github.com/the-protobuf-project/runtime-go/commit/ed0b69c46242623ccd36a03c26371cb6627d548e))
* **mcp:** implement IncomingHeadersMiddleware for HTTP to gRPC metadata mapping ([bb3b424](https://github.com/the-protobuf-project/runtime-go/commit/bb3b424dbd4587cb9493ecb9e15709a5b4a0be51))
* **mcp:** stateless streamable HTTP mode (WithStatelessMCP) ([9578515](https://github.com/the-protobuf-project/runtime-go/commit/9578515039e100b017731af602f6b2d08b07a85f))
* migrate from pulse to opentelementry for metrics and tracing ([324994e](https://github.com/the-protobuf-project/runtime-go/commit/324994ef84d9d204312500ea65ba5efb69815ae8))
* **telemetry:** runtime logs at debug, with a log level the process controls ([763b958](https://github.com/the-protobuf-project/runtime-go/commit/763b958e92fca804950f18bc3e05aa5660839c81))
* **telemetry:** runtime logs at debug, with a log level the process controls ([64379ad](https://github.com/the-protobuf-project/runtime-go/commit/64379add08ec605aa2edb5458fd637e67f54fa19))
* **telemetry:** telemetry-go v1.3.3, and profiling and baggage beside metrics, traces and logs ([6c07ad6](https://github.com/the-protobuf-project/runtime-go/commit/6c07ad6891f53ed886217db09a39a5568686254e))
* **telemetry:** telemetry-go v1.3.3, and profiling and baggage for every package ([9cd74cc](https://github.com/the-protobuf-project/runtime-go/commit/9cd74ccf52a820a74ee8359c78b81a1b9b300e69))
* **validation:** add detailed validation error handling and tests ([70cd275](https://github.com/the-protobuf-project/runtime-go/commit/70cd275896ec7b19797594513aac86a8b67f5a44))


### Bug Fixes

* **grpc:** drain HTTP gateway before stopping gRPC; WithShutdownTimeout ([e4dfbe2](https://github.com/the-protobuf-project/runtime-go/commit/e4dfbe22ac1a780d886720a1df730e51b6c0151e))
* **grpc:** end a Connect stream when the call ends, not when the client stops sending ([#116](https://github.com/the-protobuf-project/runtime-go/issues/116)) ([4fa4803](https://github.com/the-protobuf-project/runtime-go/commit/4fa48035cef3bb1fa4230ffdde3edcd2766bcb0f))
* **grpc:** let the application set grpc.health.v1 serving status ([2706583](https://github.com/the-protobuf-project/runtime-go/commit/2706583f9f937ff04220b6013ee2ec565b6069b0))
* **grpc:** let the application set grpc.health.v1 serving status ([9c5c50c](https://github.com/the-protobuf-project/runtime-go/commit/9c5c50ccfc73bb80451fc0006b88799460c01125))
* update HTTP request creation to include context in tests ([cccd374](https://github.com/the-protobuf-project/runtime-go/commit/cccd3742c357388e5d30f985c20eca0049acbc43))
