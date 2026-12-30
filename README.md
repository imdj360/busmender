# Blood SBX — Azure Service Bus Explorer

A fast, native, GPU-rendered **Azure Service Bus Explorer** written in the [Blood](https://github.com/anomalyco/blood) programming language (`pkg/ui` on Metal + CoreText), backed by a thin `qpid-proton` AMQP 1.0 C FFI transport.

![Blood SBX screenshot](docs/screenshot.png)

## Why Blood?

- **Tiny native binary:** `3.4 MB` arm64 macOS executable (Metal GPU rendering + CoreText + HTTPS/TLS + AMQP 1.0 via `qpid-proton`), vs. ~150–250 MB Electron apps.
- **Instant frames:** Sub-millisecond Metal submits (`0.75 ms` headless render at `1280×800@2x`).
- **Compile-time Safe Read-Only Mode:** `sb_core` declares `caps: []` (zero host I/O, zero FFI) and splits Azure Service Bus authority into two separate Blood services:
  - `service ServiceBusRead` (`list_entities`, `peek`)
  - `service ServiceBusWrite` (`send`, `replay_dlq`, `purge_dlq`)
  Any browse/peek/filter function declaring only `needs { ServiceBusRead }` is statically prevented by the Blood compiler from mutating queues. In the UI, cloud connections default to **Safe Read-Only Mode ON**.
- **Built-in testing:** Unit tests, `http.Client.Stub` tests for the Azure Atom XML management client, and property-based tests (`blood test`) on connection string parsing.

## Features

- **3-pane native desktop UI:**
  - Sidebar with searchable **Queues** and **Topics & Subscriptions**, live active/DLQ count pills, and session indicators (`S`)
  - Message list with **Active / Dead-Letter** tabs, instant search across ID/body/correlation/DLQ reason/properties, delivery-count badges, and DLQ reason pills
  - Message inspector with **Dead-Letter Reason & Error Description** callout banner, **Pretty JSON / Raw Body** toggle, **Properties** table, and Read-Only-gated **Replay to Active Queue**, **Edit & Resend**, and **Purge DLQ** actions
- **Three connection modes:**
  1. **Demo Mode** (default — zero setup, rich seeded queues & DLQ messages)
  2. **Local Azure Service Bus Emulator** (`emulator/docker-compose.yml` + `emulator/Config.json`, AMQP plain TCP on `localhost:5672`)
  3. **Azure Cloud** (HTTPS Atom XML management discovery + AMQP 1.0 over TLS port `5671` with CBS SAS token authentication)

## Quickstart (macOS Apple Silicon)

### 1. Prerequisites

```sh
# Install Blood (v0.0.28)
curl -fsSL https://blood-lang.org/install.sh | sh
export PATH="$HOME/.blood/bin:$PATH"

# Install Apache Qpid Proton (AMQP 1.0)
brew install qpid-proton
```

### 2. Build & run tests

```sh
blood pkg lock
blood check
blood test
blood build sb_app.main -o ./target/blood-sbx
```

### 3. Launch

```sh
# Zero-setup Demo Mode (default)
./target/blood-sbx

# Connect to the local Azure Service Bus Emulator
docker compose -f emulator/docker-compose.yml up -d
./target/blood-sbx --emulator

# Connect to a real Azure Service Bus namespace (defaults to Read-Only ON)
./target/blood-sbx --connection-string "Endpoint=sb://<ns>.servicebus.windows.net/;SharedAccessKeyName=...;SharedAccessKey=..."

# Render a headless screenshot
./target/blood-sbx --headless-render docs/screenshot.png --frames 3
```

## Architecture

```text
blood-servicebus-explorer/
├── workspace.blood          # Blood workspace + transitive capability grants
├── sb_core/                 # Pure Blood (caps: [])
│   ├── model.blood          # Entities, messages, drafts, connection config, errors
│   ├── conn_str.blood       # Azure & emulator connection string parser
│   ├── sas.blood            # Deterministic HMAC-SHA256 SAS token generator
│   ├── atom_xml.blood       # Streaming Atom XML feed parser (pkg/xml)
│   ├── format.blood         # Pretty JSON (std.json) + search/filter helpers
│   ├── effects.blood        # ServiceBusRead / ServiceBusWrite + seeded MemStore
│   └── core_tests.blood     # Unit + property-based tests
├── sb_client/               # Transport adapters (HTTP + C FFI)
│   ├── csrc/sb_amqp.{h,c}   # Thin C11 wrapper over libqpid-proton-core (AMQP 1.0)
│   ├── amqp_ffi.blood       # Blood extern service bindings + peek JSON decoder
│   ├── mgmt_http.blood      # Azure Cloud HTTPS Atom management client (pkg/http)
│   ├── emulator_config.blood# Local Service Bus Emulator Config.json parser
│   ├── live.blood           # Live dispatch helpers
│   ├── client_tests.blood   # FFI, JSON, emulator config & http.Client.Stub tests
│   ├── peek_tests.blood     # Peek against the loopback broker (binary bodies, large lists)
│   ├── resend_tests.blood   # Edit & Resend of active messages against the loopback broker
│   └── replay_tests.blood   # Dead-letter replay against the loopback broker
├── sb_app/                  # Native GPU desktop app (pkg/ui + ui.app)
│   ├── theme.blood          # Dark Azure palette & style helpers
│   ├── state.blood          # AppState, Msg, update logic & Demo Mode store
│   ├── views.blood          # 3-pane layout, inspector, Connect & Send modals
│   └── main.blood           # CLI flags + Runner loop + live op dispatch
├── sb_testbroker/           # Test-only loopback AMQP broker (C, not linked into the app)
├── sb_e2e/                  # Test-only: app state -> live operation -> loopback broker
└── emulator/                # Local Docker Service Bus Emulator setup
    ├── docker-compose.yml
    └── Config.json
```

## Honest Pre-Alpha Caveats

- **Blood is early pre-alpha (`v0.0.28`)** with no backward-compatibility guarantees before 1.0.
- **Unaudited TLS for Cloud HTTP:** Blood's built-in `tls` package is unaudited; `sb_app/main.blood` explicitly opts into `tls.Unaudited` for HTTPS Atom XML entity discovery. Do not use with production secrets without your own security review.
- **AMQP FFI boundary:** `sb_client/csrc/sb_amqp.c` links Homebrew `libqpid-proton-core` via Blood's FFI system and verifies TLS certificates against `/etc/ssl/cert.pem` for Azure Cloud connections.
- **Platform support:** Built and tested on macOS arm64. Linux/Windows builds will need matching `qpid-proton` include/lib flags in `sb_client/package.blood`.

## License

[MIT](LICENSE)
