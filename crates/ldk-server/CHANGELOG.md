# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- Authenticate to ldk-server with a hex-encoded reusable v2 macaroon
  (`ldk.macaroon` / `LDK_MACAROON`). A leftover HMAC API key is rejected
  whether it comes from `[ldk] api_key` in `config.toml` or from
  `LDK_API_KEY`, including when a macaroon is also set. Startup names both
  sources and tells the operator to set the macaroon instead. Surrounding
  whitespace on the macaroon, including a trailing newline, is trimmed.
- Document the least-privilege macaroon for this processor: `node:read`,
  `invoices:create`, `payments:send`, `payments:read`, and `events:read`.
  Prefer that revocable token over `admin.macaroon` in production.
  `admin.macaroon` also grants on-chain sends, channel management and
  force-close, message signing, and macaroon management.
- Pin `ldk-server-client` to lightningdevkit/ldk-server `d7e7a2e`, including
  macaroon auth, `Payment.payment_id`, and string page tokens.
- Regtest reads `admin.macaroon`, opens channels with the amount oneof, and
  fails held HTLCs with `Bolt11FailForId`.
- Updated all CDK dependencies from `0.18.1` to `0.18.2`.

### Fixed

- Fixed intermittent `Payment not found` failures in the direct BOLT11 send and
  gRPC melt regtest scenarios by waiting for payment history to catch up with
  live payment status before asserting hash-based results.

## [0.1.0] - 2026-09-02

### Added

- `ldk.payment_methods` (`LDK_PAYMENT_METHODS`) to restrict which payment
  methods the processor advertises, so it can run alongside another payment
  backend instead of claiming every rail. Defaults to advertising everything.

- A crate-local `Cargo.lock` and locked development commands for reproducible
  standalone builds.
- An opt-in regtest integration suite (`--features regtest-tests`,
  `just test-regtest`) that runs the backend and the processor binary against
  two real `ldk-server` daemons on a regtest `bitcoind`, covering BOLT11 and
  BOLT12 receive/send, held-HTLC failure semantics, invoice expiry,
  processor restarts, and a full Cashu mint/melt round trip. The daemon
  binary is taken from `LDK_SERVER_EXE` when set, otherwise it is cloned and
  built from the same upstream revision pinned in `Cargo.toml`.
- A `lib.rs` target exposing the `backend`, `error`, and `settings` modules
  so integration tests can exercise the backend directly. The binary now
  consumes the library instead of declaring the modules itself.

### Changed

- Renamed the backend-specific `config.toml` section from `[backend]` to
  `[ldk]`.
- Updated the CDK integration to `0.18.0` and payment-processor protocol
  4.0.0, including BOLT12 description capability advertisement and
  scheme-free client hosts.
- TLS mode now authenticates mint clients with `tls_client_ca_path`.
- Updated the documented `cdk-mintd` configuration for the 0.18
  database-authoritative payment-backend model.

- Replaced the `CDK_LDK_*` environment namespace with shared `SERVER_*`,
  `TLS_*`, and `ALLOW_INSECURE` variables plus backend-specific `LDK_*`
  variables. Environment values are now applied through Figment providers,
  and booleans accept only `true` or `false`.

### Fixed

- Updated the opt-in regtest backend configuration for the advertised payment
  methods setting.
- Outgoing LDK payment success and failure events are now correlated with CDK
  melt quote IDs, allowing pending melts to finalize or compensate instead of
  waiting indefinitely. The regtest suite also reports scenario progress and
  bounds Cashu melt confirmation waits.
- Unmatched outgoing LDK payment events are buffered and joined when the melt
  quote ID is registered, instead of polling the event stream. This keeps
  incoming payment notifications moving if a success/failure arrives before
  `make_payment` stores its correlation keys.
- The payment processor now fails closed without TLS unless plaintext is
  explicitly enabled with `allow_insecure`, warning more strongly when the
  effective bind address is not loopback.

[Unreleased]: https://github.com/cashubtc/cdk-payment-processors/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/cashubtc/cdk-payment-processors/releases/tag/v0.1.0
