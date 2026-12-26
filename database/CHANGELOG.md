# Changelog

## [0.1.1](https://github.com/the-protobuf-project/runtime-go/compare/database/v0.1.0...database/v0.1.1) (2026-12-26)


### Bug Fixes

* **deps/database:** bump the ArangoDB driver to 2.5.0, the MongoDB driver to 2.11.0 and grpc to 1.86.0 ([#172](https://github.com/the-protobuf-project/runtime-go/issues/172)) ([58f006a](https://github.com/the-protobuf-project/runtime-go/commit/58f006ad18b7570bc38b4c1b5747630e279ca540))

## 0.1.0 (2026-12-05)


### Features

* Cloudflare D1, Workers KV and CDN purge ([#112](https://github.com/the-protobuf-project/runtime-go/issues/112)) ([4374d15](https://github.com/the-protobuf-project/runtime-go/commit/4374d15b302c6716a1024c32392f088a230e8597))
* **database:** add examples for keyvalue, sql, and timeseries storage ([94e3908](https://github.com/the-protobuf-project/runtime-go/commit/94e3908a3be0b7f1f7c7f129d8564bb544ab8cbb))
* **database:** add TimescaleDB support with time-series capabilities ([7b73867](https://github.com/the-protobuf-project/runtime-go/commit/7b7386727526e4ddef470ff28b92ba5197a016d1))
* **database:** d1.Client, SQL without proto under the D1 driver ([#113](https://github.com/the-protobuf-project/runtime-go/issues/113)) ([8338cad](https://github.com/the-protobuf-project/runtime-go/commit/8338cadd464b11455ea2faaf78bd8cd2a30db193))
* **database:** enhance connection management with configurable pool settings for MongoDB and ArangoDB; add PostgreSQL and MySQL services to Docker compose ([4a70591](https://github.com/the-protobuf-project/runtime-go/commit/4a705918b539f77ac4c8cf4b59cad4b10006b163))
* **database:** filterx, the AIP-160/132 list engines the generated filter specs import ([230eeaf](https://github.com/the-protobuf-project/runtime-go/commit/230eeaf68eeacb01493c1d705b58063c63c20106))
* **database:** filterx, the AIP-160/132 list engines the generated filter specs import ([92f57d2](https://github.com/the-protobuf-project/runtime-go/commit/92f57d252b9c422f07fd4bfc08b91ed241007cd0))
* **database:** osx, and the store side of servicex in repox ([#106](https://github.com/the-protobuf-project/runtime-go/issues/106)) ([a8f090d](https://github.com/the-protobuf-project/runtime-go/commit/a8f090d59b0d40bfe02057520c3bcad16b78c3ba))
* **database:** repox, the runtime the generated repositories build on ([#100](https://github.com/the-protobuf-project/runtime-go/issues/100)) ([6f3114a](https://github.com/the-protobuf-project/runtime-go/commit/6f3114a7f8c3895aff486ebc3cfa0ac3230d8a81))
* **database:** storex, the GORM store runtime the generated stores import ([4927fe0](https://github.com/the-protobuf-project/runtime-go/commit/4927fe0d5ed92177d0f3d92160e0a8e49a7c9dd9))
* **database:** storex, the GORM store runtime the generated stores import ([a265921](https://github.com/the-protobuf-project/runtime-go/commit/a26592194a2af73599df70ca1b40f6fe7edc571a))
* **grpc:** add A2A and MCP support with comprehensive tests ([e3dbd49](https://github.com/the-protobuf-project/runtime-go/commit/e3dbd49df37533411f8bd299ceb3e01c1e3eb78f))
* **grpc:** add A2A and MCP support with comprehensive tests ([cee0d04](https://github.com/the-protobuf-project/runtime-go/commit/cee0d04267cab5a0b0e540693eb232d3e91e4d0d))
* implement Redis stream handler for backend-agnostic messaging ([a7a1a07](https://github.com/the-protobuf-project/runtime-go/commit/a7a1a0758c8e7a1b815b556622b7c1e069063c2f))
* introduce SetScanner interface for efficient set traversal ([0b508e5](https://github.com/the-protobuf-project/runtime-go/commit/0b508e543623d37d263fbc27b491e95eb3542f7d))
* **redis:** implement pub/sub stream management with Redis ([2a9ad80](https://github.com/the-protobuf-project/runtime-go/commit/2a9ad8083033357ce48a7f7dd64c3d5a138df31c))
* **redis:** implement Redis driver for proto-based resource management ([c3d204f](https://github.com/the-protobuf-project/runtime-go/commit/c3d204fd50a94e972850852f669a4eb0479c9844))
* **redis:** implement Redis driver for proto-based resource management ([79bb275](https://github.com/the-protobuf-project/runtime-go/commit/79bb275edee78b7b30b751af095c532b525559fd))
* **store:** implement core store functionality with resource management ([0231584](https://github.com/the-protobuf-project/runtime-go/commit/0231584604128cf17da7d4b76ed135fa26933008))
* **telemetry:** agents, network, events, caldav and served drivers observed by default ([98385b1](https://github.com/the-protobuf-project/runtime-go/commit/98385b147b4da7abdce525b98301145ff7ebc2de))
* **telemetry:** agents, network, events, caldav and served drivers observed by default ([b6a0674](https://github.com/the-protobuf-project/runtime-go/commit/b6a06745ea832b10de55b8775166857a415082b4))
* **telemetry:** every database, cache and streams provider observed by default ([a6e11a4](https://github.com/the-protobuf-project/runtime-go/commit/a6e11a4330350dc31a99f9229992ae03818636d8))
* **telemetry:** every database, cache and streams provider observed by default ([175f5e2](https://github.com/the-protobuf-project/runtime-go/commit/175f5e2820376783be2724430e559a72ff811128))
* **telemetry:** runtime logs at debug, with a log level the process controls ([763b958](https://github.com/the-protobuf-project/runtime-go/commit/763b958e92fca804950f18bc3e05aa5660839c81))
* **telemetry:** runtime logs at debug, with a log level the process controls ([64379ad](https://github.com/the-protobuf-project/runtime-go/commit/64379add08ec605aa2edb5458fd637e67f54fa19))


### Bug Fixes

* **database:** OpenSearch scans name their sort; nested JSON presence matches ([#107](https://github.com/the-protobuf-project/runtime-go/issues/107)) ([c425cef](https://github.com/the-protobuf-project/runtime-go/commit/c425ceffa12045e0c0c4ffa0754cad70ca352c55))
