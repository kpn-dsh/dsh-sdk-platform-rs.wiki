# DSH SDK v0.5.0 Migration Guide

As of **v0.5.0**, the SDK has introduced several changes, including feature flag modifications, renamed modules, and deprecated APIs. This guide covers everything you need to update your code with minimal friction.

Per **v0.6.0**  the majority of the deprecated APIs will be removed. No new breaking changes are planned for **v0.6.0**.

---

## Table of Contents

1. [Overview](#overview)  
2. [Breaking Changes Summary](#tldr)  
   1. [Most Common Usage (Kafka Consumer/Producer)](#most-common-usage-kafka-consumerproducer)  
3. [Changed Feature Flags](#changed-feature-flags)  
4. [Breaking API Changes](#breaking-api-changes)  
   1. [Properties / Dsh](#1-properties--dsh)
   2. [DshError](#2-dsherror)
   3. [Kafka Protocol](#3-kafka-protocol)
   4. [Graceful Shutdown](#4-graceful-shutdown)
   5. [Metrics](#5-metrics)
   6. [MQTT Protocol (Protocol Token Fetcher)](#6-mqtt-protocol-protocol-token-fetcher)
   7. [REST API (Management API)](#7-rest-api-management-api)
   8. [DLQ (Dead Letter Queue)](#8-dlq-dead-letter-queue)

---

## Overview

In version **v0.5.0**, the DSH SDK was updated to:
- Simplify feature flags.
- Focus on a more modular design.
- Rename certain modules and types for clarity.
- Move or remove old, re-exported dependencies (e.g., `rdkafka`).
- Deprecate older items with clear instructions on new usage.

Although most of the original APIs still exist, they are marked *deprecated* and will be removed by **v0.6.0**. Each deprecated API includes guidance on its replacement.

---

## TL;DR

Below is a short snippet showing how to migrate the most common usage scenario—creating a DSH-compatible RDKafka consumer:

### Most Common Usage (Kafka Consumer/Producer)

1. **Add `dsh_sdk` and `rdkafka` to `Cargo.toml`:**

   ```toml
   [dependencies]
   dsh_sdk = { version = "0.5" }
   rdkafka = { version = "0.37", features = ["cmake-build", "ssl-vendored"] }
   ```

2. **Create your consumer/producer** (new way in v0.5.x):

   ```rust
   use dsh_sdk::DshKafkaConfig; // trait
   use rdkafka::consumer::{StreamConsumer, Consumer};
   use rdkafka::producer::{FutureProducer, Producer};
   use rdkafka::ClientConfig;

   #[tokio::main]
   async fn main() {
       // v0.5.x approach
       let consumer: StreamConsumer = ClientConfig::new()
           .set_dsh_consumer_config()
           .create()
           .unwrap();
       let producer: FutureProducer = ClientConfig::new()
           .set_dsh_producer_config()
           .create()
           .unwrap();

       // Old (deprecated) approach prior to v0.5.0
       // let dsh_properties = dsh_sdk::Properties::get();
       // let consumer: StreamConsumer = dsh_properties.consumer_rdkafka_config().create().unwrap();
       // let producer: FutureProducer = dsh_properties.producer_rdkafka_config().create().unwrap();
   }
   ```

**Tips**  
- Re-exports for `rdkafka` have been removed. You must import `rdkafka` directly.

<details>
<summary>Add Rdkafka to cargo.toml</summary>

If you were using the `rdkafka-ssl` feature flag:
```toml
dsh_sdk = { version = "0.5", features = ["rdkafka-config"] , default-features = false }
rdkafka = { version =  "0.37", features = ["cmake-build", "ssl"] }
```

If you were using the `rdkafka-ssl-vendored` feature flag:
```toml
dsh_sdk = { version = "0.5", features = ["rdkafka-config"] , default-features = false }
rdkafka = { version =  "0.37", features = ["cmake-build", "ssl-vendored"] }
```
</details>

---

## Changed Feature Flags

The SDK’s feature flags have been restructured for clarity and future-proofing. Here’s the old vs. new layout:

| **Feature**                | **Default v0.5.0** | **Default v0.4.0** | **Feature Removed?** | **Remarks**                                                                                                                     |
|----------------------------|--------------------|--------------------|----------------------|---------------------------------------------------------------------------------------------------------------------------------|
| `bootstrap`               | ✅                  | ✅                  |                      | Core setup for DSH SDK (no change).                                                                                            |
| `kafka`                   | ✅                  | -                  | New                  | Exposes the `DshKafkaConfig` trait.                                                                                            |
| `rdkafka-config`          | ✅                  | -                  | New                  | Adds the RDKafka implementation of `DshKafkaConfig`.                                                                            |
| `schema-store`            | -                  | -                  | New                  | Client to interact with a schema store.                                                                                        |
| `management-api-token-fetcher` | -             | -                  | -                    | Renamed replacement for `rest-token-fetcher`; more accurate naming.                                                             |
| `protocol-token`          | -                  | -                  | -                    | Renamed replacement for `mqtt-token-fetcher`; more accurate naming.                                                             |
| `dlq`                     | -                  | -                  | -                    | Allows use of the Dead Letter Queue module.                                                                                    |
| `graceful-shutdown`       | -                  | ✅                  | -                    | Moves the graceful shutdown logic to `dsh_sdk::utils::graceful_shutdown`.                                                      |
| `metrics`                 | -                  | ✅                  | -                    | Simplifies metric exposure; no longer re-exports third-party crates.                                                           |
| `rdkafka-ssl`             | -                  | ✅                  | **Removed**          | Use your own custom RDKafka config + features (e.g., `"ssl"`) in your project.                                                 |
| `rdkafka-ssl-vendored`    | -                  | -                  | **Removed**          | Same approach as above, but with `"ssl-vendored"`.                                                                             |
| `rest-token-fetcher`      | -                  | -                  | **Renamed**          | Renamed to `management-api-token-fetcher`.                                                                                     |
| `mqtt-token-fetcher`      | -                  | -                  | **Renamed**          | Renamed to `protocol-token`.                                                                                           |

---

## Breaking API Changes

### 1. Properties / Dsh

#### `Properties` Struct Renamed to `Dsh`
- Old: `dsh_sdk::Properties`  
- New: `dsh_sdk::Dsh`  

**Reason**: The struct manages more than just “properties,” so `Dsh` better reflects its all-in-one nature.

**What changed**:
- Some methods from `Properties` have been moved or deprecated.  

#### New Methods
- `dsh.kafka_config()` returns a `KafkaConfig` struct with all Kafka config options (behind the `kafka` feature).

#### Deprecated Methods
- `dsh.consumer_rdkafka_config()` → use [`ClientConfig::new().set_dsh_consumer_config()`](#dshkafkaconfig-trait)  
- `dsh.producer_rdkafka_config()` → use [`ClientConfig::new().set_dsh_producer_config()`](#dshkafkaconfig-trait)  
- `dsh.kafka_brokers()` → moved to `dsh.kafka_config().kafka_brokers()` (feature `kafka`)  
- `dsh.kafka_group_id()` → `dsh.kafka_config().group_id()` (feature `kafka`)  
- `dsh.kafka_auto_commit()` → `dsh.kafka_config().enable_auto_commit()` (feature `kafka`)  
- `dsh.kafka_auto_offset_reset()` → `dsh.kafka_config().auto_offset_reset()` (feature `kafka`)  

#### Removed Default Implementation
The `Properties::default()` constructor is gone in `Dsh` because it unintentionally produced incorrect local config. Which was not intended to be available in Public API.

#### `reqwest_client_config` and `reqwest_blocking_client_config`
No longer return a `Result` as building these configs are now infallible operations.

---

### 2. DshError

#### `DshError` Enum Split Up
- The main `DshError` still exists as a wrapper around errors from different modules:
  - `CertificatesError` (from `dsh_sdk::certificates`)  
  - `DatastreamError` (from `dsh_sdk::datastream`)  
  - `UtilsError` (from `dsh_sdk::utils`)

**Why?**  
Modules are now more self-contained, with each providing its own error type. This allows better maintainability and avoids mixing feature-flagged code in a single error enum.

---

### 3. Kafka Protocol

#### `DshKafkaConfig` Trait
- New trait under the `kafka` feature for an abstract way of building Kafka clients with DSH config.
- Its RDKafka-specific implementation is behind the `rdkafka-config` feature.

**RDKafka Implementation**  
When `rdkafka-config` is enabled, you get:

<details>
<summary>How to use RDKafka</summary>

```toml
dsh_sdk = { version = "0.5", features = ["rdkafka-config"] , default-features = false }
rdkafka = { version =  "0.37", features = ["cmake-build", "ssl"] }
```

```rust
use dsh_sdk::DshKafkaConfig;
use rdkafka::consumer::{StreamConsumer, Consumer};
use rdkafka::producer::{FutureProducer, Producer};
use rdkafka::ClientConfig;

#[tokio::main]
async fn main() {
    // v0.5.x approach
    let consumer: StreamConsumer = ClientConfig::new().set_dsh_consumer_config().create().unwrap();
    let producer: FutureProducer = ClientConfig::new().set_dsh_producer_config().create().unwrap();
}
```
</details>

#### Removed `rdkafka` Re-Export
- You must now import `rdkafka` directly.  
- Feature flags like `rdkafka-ssl` and `rdkafka-ssl-vendored` are gone, so configure these features in your own `Cargo.toml`.

---

### 4. Graceful Shutdown

- The `Shutdown` struct is moved to `dsh_sdk::utils::graceful_shutdown`.
- No major functional changes besides the relocation.

---

### 5. Metrics

- **Moved** to `dsh_sdk::utils::metrics`. 

**What changed**:
- The re-export of crates `prometheus` and `lazy_static` are removed to prevent version collisions and furure breaking changes.
- `start_http_server(port, fn() -> String)` is now the standard method: 
  - You supply a function that returns a `String` of your metrics (Prometheus or otherwise).  
  - The SDK only handles the HTTP server part.

See the [expose metrics](https://github.com/kpn-dsh/dsh-sdk-platform-rs/blob/main/dsh_sdk/examples/expose_metrics.rs) example for a reference implementation.

<details>
<summary>Add `prometheus` or `lazy_static` to your `Cargo.toml` if you still want to use them.</summary>

```toml
dsh_sdk = { version = "0.5", default-features = false, features = ["metrics"] }
prometheus = { version = "0.13", features = ["process"] }
lazy_static = "1.5"
```
</details>

---

### 6. MQTT Protocol (Protocol Token Fetcher)

- Feature flag `mqtt-token-fetcher` → renamed to `protocol-token`.
- The logic is moved to `dsh_sdk::protocol_adapters`.
- `MqttTokenFetcher` → renamed to `ApiClientTokenFetcher`.
- Code is refactored to follow the `partial` and `full` mediation pattern.

Use `protocol-token` to get or refresh tokens for the MQTT and HTTP protocol.

---

### 7. REST API (Management API)

- Feature flag `rest-token-fetcher` → renamed to `management-api-token-fetcher`.
- The logic is in `dsh_sdk::management_api`.
- `RestTokenFetcher` → `ManagementApiTokenFetcher`.
- `RestTokenFetcherBuilder` → `ManagementApiTokenFetcherBuilder`.

New naming clarifies these tokens are specifically for the Management API. Just enable the `management-api-token-fetcher` feature.

---

### 8. DLQ (Dead Letter Queue)

#### Moved to `dsh_sdk::utils::dlq`
- `DlqChannel` is an alias to the MPSC channel used for DLQ to send `SendToDlq` messages.
- Simplified usage: call `Dlq::start(shutdown)` to get a `DlqChannel`.
    - No need to spin up own thread
- No longer requires `Properties` (renamed `Dsh`); uses the `DshKafkaConfig` trait under the hood to configure the producer.

**Graceful Shutdown**  
The `Dlq` runs until the `DlqChannel` is dropped, at which point it finishes sending leftover messages. Therefore:
- **Never** keep an owned `DlqChannel` in `main`; pass it to worker tasks. Otherwise, a deadlock can occur, preventing full shutdown.
- The SDK ensures that if `Shutdown` is triggered, the DLQ still finishes sending.

See the [DLQ implementation example](https://github.com/kpn-dsh/dsh-sdk-platform-rs/blob/main/dsh_sdk/examples/dlq_implementation.rs) for reference.

### 10. Platform enum

- Renamed methods of the `Platform` enum:
    - `Platform::rest_client_id` → `Platform::management_api_client_id`
    - `Platform::endpoint_rest_api` → `Platform::endpoint_management_api`
    - `Platform::endpoint_rest_api_token` → `Platform::endpoint_management_api_token`
    - `Platform::endpoint_mqtt_token` → `Platform::endpoint_protocol_token`

---

## Conclusion

**v0.5.0** aims to streamline the DSH SDK and make it more modular, flexible, and future-proof. While many APIs are deprecated, they remain available for backward compatibility until **v0.6.0**, except for some re-exports of `rdkafka`, `prometheus` and `lazy_static`. Please consider updating as soon as possible, especially for new projects or if you rely on unmaintained features.

**Key Points**:
1. **`Properties`** → **`Dsh`**  
2. **Use `DshKafkaConfig`** for Kafka setup  
3. **Import `rdkafka`** directly  
4. **Check new feature flags** & remove old ones  
5. **Graceful shutdown, metrics, DLQ** are in the `utils` submodules  
6. **`rest-token-fetcher`** → **`management-api-token-fetcher`**  
7. **`mqtt-token-fetcher`** → **`protocol-token`**

We hope these changes clarify usage and reduce confusion. If you encounter any issues, check the examples directory for reference or open an issue on GitHub!
