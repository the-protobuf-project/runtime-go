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
