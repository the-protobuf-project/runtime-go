# Changelog

runtime-go is consumed from main; there are no release tags yet. Changes land
here under Unreleased until there are.

## Unreleased

### Added

- grpc: the `runtime_plainbanner` build tag. The startup banner prints the
  same facts (service name, version, environment, build, every listener and
  the warnings below them) as plain aligned text using only the standard
  library, so a size-sensitive binary drops go-figure, tablewriter and
  fatih/color: a minimal HybridServer is 2.2 MB smaller stripped. The default
  build is unchanged, and HTTP/3 stays compiled in either way.
- grpc: `WithHTTP3Certificate(tls.Certificate)`, an in-memory certificate for
  the experimental HTTP/3 listener alone. The gRPC and HTTP ports stay
  plaintext unless `WithCertificates` is given too, so a server with
  cleartext TCP listeners can serve HTTP/3.
- grpc: with HTTP/3 on and the HTTP port on TLS, its responses carry
  `Alt-Svc: h3=":<port+1>"; ma=86400`, as doc.go described.

### Fixed

- grpc: doc.go's TLS and HTTP/3 sections named options that do not exist
  (`Options.TLS`, `Options.H3`).
