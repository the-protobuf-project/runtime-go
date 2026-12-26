# Changelog

## [0.1.1](https://github.com/the-protobuf-project/runtime-go/compare/agents/v0.1.0...agents/v0.1.1) (2026-12-26)


### Bug Fixes

* **deps/agents:** bump go-sdk to 1.9.1, jsonschema-go to 0.4.4 and grpc to 1.86.0 ([#157](https://github.com/the-protobuf-project/runtime-go/issues/157)) ([18f7941](https://github.com/the-protobuf-project/runtime-go/commit/18f7941e21a90e988448bb2d678cdf05bb86384b))

## 0.1.0 (2026-12-05)


### Features

* Enhance MCP service handling and ICalendar range support ([a76d56a](https://github.com/the-protobuf-project/runtime-go/commit/a76d56a9756b1da24f7eb22836bafd0ada426f84))
* **grpc:** add A2A and MCP support with comprehensive tests ([e3dbd49](https://github.com/the-protobuf-project/runtime-go/commit/e3dbd49df37533411f8bd299ceb3e01c1e3eb78f))
* **grpc:** add A2A and MCP support with comprehensive tests ([cee0d04](https://github.com/the-protobuf-project/runtime-go/commit/cee0d04267cab5a0b0e540693eb232d3e91e4d0d))
* **mcp:** add cache hinting functionality with tests ([e63524c](https://github.com/the-protobuf-project/runtime-go/commit/e63524c031605cc71dc5f80680b40385b9608bb7))
* **mcp:** add cache hinting functionality with tests ([647f4b6](https://github.com/the-protobuf-project/runtime-go/commit/647f4b6529ca83daf0a05769292bd8d2ec041588))
* **mcp:** add elicitation handling with Ask, AskPending, and MergeAnswers functions ([216a211](https://github.com/the-protobuf-project/runtime-go/commit/216a2112f43e671b7317a72e382f140ace559f57))
* **mcp:** implement IncomingHeadersMiddleware for HTTP to gRPC metadata mapping ([bb3b424](https://github.com/the-protobuf-project/runtime-go/commit/bb3b424dbd4587cb9493ecb9e15709a5b4a0be51))
* **mcp:** stateless streamable HTTP mode (WithStatelessMCP) ([9578515](https://github.com/the-protobuf-project/runtime-go/commit/9578515039e100b017731af602f6b2d08b07a85f))
* **telemetry:** agents, network, events, caldav and served drivers observed by default ([98385b1](https://github.com/the-protobuf-project/runtime-go/commit/98385b147b4da7abdce525b98301145ff7ebc2de))
* **telemetry:** agents, network, events, caldav and served drivers observed by default ([b6a0674](https://github.com/the-protobuf-project/runtime-go/commit/b6a06745ea832b10de55b8775166857a415082b4))


### Bug Fixes

* **agents:** report a service that fails before ready, every time ([#101](https://github.com/the-protobuf-project/runtime-go/issues/101)) ([c3d1b2a](https://github.com/the-protobuf-project/runtime-go/commit/c3d1b2a49404d7573563a009044727b8bf5c9c71))
