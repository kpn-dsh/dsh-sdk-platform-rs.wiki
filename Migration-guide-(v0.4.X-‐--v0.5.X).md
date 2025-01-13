As per V0.5.0 the SDK has some major changes, including some feature flag changes.

# TL;DR
In version 0.5.0 the API is changed to make it more clear and future proof. However, allmost all the original API's are still available, but are marked as deprecated with a description on where to find the function in the new API.

Most common usage of the SDK is to create a DSH compatible RDKafka consumer.
In v0.5.X the re-export of RDKafka is removed and the way to get a configured client is changed.

`cargo.toml`
```toml
[dependencies]
dsh_sdk = { version = "0.5" }
rdkafka = { version =  "0.37", features = ["cmake-build", "ssl-vendored"] }
```
Your code (you mignt need to run "cargo update" to fix RDKafka conflict, as rdkafka 0.36.X can be cached)
```Rust
use dsh_sdk::DshKafkaConfig;
use rdkafka::consumer::{StreamConsumer, Consumer};
use rdkafka::producer::{FutureProducer, Producer};
use rdkafka::ClientConfig;

#[tokio::main]
async fn main() {
    // Per v0.5.X
    let consumer: StreamConsumer = ClientConfig::new().set_dsh_consumer_config().create().unwrap();
    let producer: FutureProducer = ClientConfig::new().set_dsh_producer_config().create().unwrap();

    // Deprecated since v0.5.0 (old way of getting a rdkafka client)
    let dsh_properties = dsh_sdk::Properties::get();
    let consumer: StreamConsumer = dsh_properties.consumer_rdkafka_config().create().unwrap();
    let producer: FutureProducer = dsh_properties.producer_rdkafka_config().create().unwrap();
}
```

# Changed feature flags

The features flags are changed to make things more cleart and future proof.

| Feature| Defaultv0.5.0 | Default v0.4.0 | Feature removed | Remark |
|---|---|---|---|---|
| `bootstrap`| ✅ | ✅| | |
| `kafka`| ✅ | | | New feature flag, contains DshKafkaConfig trait|
| `rdkafka-config `| ✅ | | | New feature flag, DshKafkaConfig implementation for RDkafka |
| `schema-store` | || | New feature flag, Client to interact with schema store |
| `management-api-token-fetcher` | | | | Replacement for `rest-token-fetcher`, renamed as this is name makes more sense |
| `protocol-token-fetcher` | | | | Replacement for `mqtt-token-fetcher`, renamed as this token fetcher is also used for HTTP protocol |
| `dlq`| | | | |
| `graceful-shutdown`| | ✅ | | |
| `metrics`| | ✅| | Re-exports of `prometheus` & `lazy_static` removed, only expose metrics http server is available |
| `rdkafka-ssl`| | ✅| removed | Public re-export removed, rdkafka needs to be imported by yourself! |
| `rdkafka-ssl-vendored` | | | removed | Public re-export removed, rdkafka needs to be imported by yourself! |
| `rest-token-fetcher` | | | renamed | Renamed to `management-api-token-fetcher` |
| `mqtt-token-fetcher` | | | renamed | Renamed to`protocol-token-fetcher` |

# Breaking API Changes
Below are all the breaking changes discussed and how to mitigate them.

## Properties / Dsh

### `Properties` struct renamed to `Dsh`
The `Properties` struct is renamed to  `Dsh` as the struct is more then just the Properties. Some of the methods are deprecated and moved to other parts in the API.

### New methods
- `self.kafka_config()` returns a `KafkaConfig` struct with all the Kafka configuration options (part of `kafka` feature flag)

### Deprecated methods
- `self.consumer_rdkafka_config` is deprecated, see [Rdkafka implementation](#dshkafkaconfig-rdkafka-implementation) on how to get a configured Kafka client
- `self.producer_rdkafka_config` is deprecated, see [Rdkafka implementation](#dshkafkaconfig-rdkafka-implementation) on how to get a configured Kafka client
- `self.kafka_brokers()` moved to `self.kafka_config().kafka_brokers()` and is part of `kafka` feature flag 
- `self.kafka_group_id()` moved and renamed to `self.kafka_config().group_id()` and is part of `kafka` feature flag
- `self.kafka_auto_commit()` moved and renamed to `self.kafka_config().auto_commit()` and is part of `kafka` feature flag
- `self.kafka_auto_offset_reset()` moved and renamed to `self.kafka_config().auto_offset_reset()` and is part of `kafka` feature flag

### Removed default implementation
The `Properties` struct had a default implementation. This is removed in the `Dsh` struc as this resulted to incorrect usage of the SDK. It used to return a `Properties` struct with default values pointing to localhost, this was never intended to be Public API.

### Reqwest_client_config no longer returns in a Result
The `reqwest_client_config` and `reqwest_blocking_client_config` methods do not return a Result anymore.

## DshError

### `DshError` enum split up
All the errors are now split up per module and thus also per feature flag. This is for maintainabity as the the enums don't require feature flags inside anymore and to avoid unnessecary breaking changes in the future.

### `DshError`
The `DshError` enum is now a wrapper around the different error types of the [`certificates`], `datastream` and `utils` error types. You can use source() to get the original error, or crates like [anyhow](https://crates.io/crates/anyhow) to properly report the whole error. This error type is only returned by the `Dsh` struct.

### `CertificatesError`
The `dsh_sdk::certificates::CertificatesError` enum will be returned by the `Cert` struct and contains all the errors related to the certificate management.

### `DatastreamError`
The `dsh_sdk::datastream::DatastreamError` enum will be returned by the `Datastream` struct and contains all the errors related to the datastream management.

### `UtilsError`
The `dsh_sdk::utils::UtilsError` enum will be returned by the `Utils` struct and contains all the errors related to the utility functions.

## Kafka protocol

### `DshKafkaConfig` trait added
The `DshKafkaConfig` trait is added to have an abstract way of getting a configured Kafka client. The trait falls under the `kafka` feature flag. 

### `DshKafkaConfig` Rdkafka implementation
The RDkafka implementation of the `DshKafkaConfig` trait falls under the `rdkafka-config` feature flag (default feature). This is the recommended way to get a configured Kafka client.
<details>
<summary>How to use</summary>

See [here](#rdkafka-re-export-removed) how to import RDkafka with the same features as the SDK was imported.

Code:
```Rust
use dsh_sdk::DshKafkaConfig;
use rdkafka::consumer::{StreamConsumer, Consumer};
use rdkafka::producer::{FutureProducer, Producer};
use rdkafka::ClientConfig;

#[tokio::main]
async fn main() {
    // Per v0.5.X
    let consumer: StreamConsumer = ClientConfig::new().set_dsh_consumer_config().create().unwrap();
    let producer: FutureProducer = ClientConfig::new().set_dsh_producer_config().create().unwrap();

    // Deprecated since v0.5.0 (old way of getting a rdkafka client)
    let dsh_properties = dsh_sdk::Properties::get();
    let consumer: StreamConsumer = dsh_properties.consumer_rdkafka_config().create().unwrap();
    let producer: FutureProducer = dsh_properties.producer_rdkafka_config().create().unwrap();
}
```
</details>


### Removed `rdkafka` re-export
The re-export of RDkafka is removed as well as the `rdkadka-ssl` and `rdkafka-ssl-vendored` feature flags. The reason for this is that the re-export of RDkafka caused breaking changes and limited the user in avaiable options. As deprecation warnings are not shown for re-exported functions, the re-export is removed already in v0.5.X. 

<details>
<summary>Add Rdkafka to cargo.toml</summary>

### rdkadka-ssl
If you were using the `rdkafka-ssl` feature flag, this will be the equivelant in v0.5.0
```toml
dsh_sdk = { version = "0.5", features = ["rdkafka-config"] , default-features = false }
rdkafka = { version =  "0.37", features = ["cmake-build", "ssl"] }
```

### rdkafka-ssl-vendored
If you were using the `rdkafka-ssl-vendored` feature flag, this will be the equivelant in v0.5.0
```toml
dsh_sdk = { version = "0.5", features = ["rdkafka-config"] , default-features = false }
rdkafka = { version =  "0.37", features = ["cmake-build", "ssl-vendored"] }
```
</details>

## Graceful shutdown

### Moved to `dsh_sdk::utils::graceful_shutdown`
The `GracefulShutdown` struct is moved to the `dsh_sdk::utils::graceful_shutdown` module as this is not a core part of the SDK nor DSH. This is to make the SDK more clear and future proof.

## Metrics
The metrics feature is much more simplified and versatile, as it does not depend on external crates anymore, but you can provide your own metrics implementation. The SDK only provides a way to expose the metrics via an HTTP server.

### Moved to `dsh_sdk::utils::metrics`
The `Metrics` is moved to the `dsh_sdk::utils::metrics` module as it is not a core part of the SDK nor DSH. This is to make the SDK more clear and future proof.

### `start_http_server` method requires extra parameter
The `start_http_server` method now requires a 'fn() -> String' as input. The function should be defined by the user and should gather all metrics and encode it as String. This is to make the http server compatible with most metrics implementations, without making the SDK dependant on them.

See the [expose metrics](https://github.com/kpn-dsh/dsh-sdk-platform-rs/blob/main/dsh_sdk/examples/expose_metrics.rs) example for reference.

### `prometheus` and `lazy_static` re-export removed
As part of the `metrics`, feature [`prometheus`](https://crates.io/crates/prometheus) and [`lazy_static`](https://crates.io/crates/lazy_static) were re-exported. These re-exports are now removed. This is done to avoid breaking changes in the furure. 

Also the [`prometheus`](https://crates.io/crates/prometheus) crate is not the official crate for Prometheus metrics. As for [`lazy_static`](https://crates.io/crates/lazy_static)s functionality, this is now part of the Rust standard library and stable for quite some time, see [`OnceLock`](https://doc.rust-lang.org/beta/std/sync/struct.OnceLock.html) for more information.

If  you still want to use these crates, you can add them to your `cargo.toml` file.
<details>
<summary>Use `prometheus` and/or `lazy_static` in your project
</summary>

```toml
dsh_sdk = { version = "0.5", default-features = false, features = ["metrics"] }
prometheus = { version = "0.13", features = ["process"] }
lazy_static = "1.5"
```

Then you can follow the [expose metrics](https://github.com/kpn-dsh/dsh-sdk-platform-rs/blob/main/dsh_sdk/examples/expose_metrics.rs) example to expose the metrics.
</details>

## MQTT protocol (Protocol token fetcher)

### Featue flag `mqtt-token-fetcher` renamed to`protocol-token-fetcher`
The `mqtt-token-fetcher` feature flag is renamed to `protocol-token-fetcher` as this token fetcher is also used for the HTTP protocol. The `mqtt-token-fetcher` feature flag is still available in v0.5.0, but is deprecated and will be removed in v0.6.0.

### Moved to `dsh_sdk::protocol_adapters`
The `MqttTokenFetcher` logic is moved to the `dsh_sdk::protocol_adapters` module as this token fetcher is also used for the HTTP protocol. The `MqttTokenFetcher` struct is still available in v0.5.0, but is deprecated and will be removed in v0.6.0.

### `MqttTokenFetcher` renamed to `ProtocolTokenFetcher`
The `MqttTokenFetcher` struct is renamed to `ProtocolTokenFetcher` as this token fetcher is also used for the HTTP protocol. The `MqttTokenFetcher` struct is still available in v0.5.0, but is deprecated and will be removed in v0.6.0.

## Rest API (Management API)

### Featue flag `rest-token-fetcher` renamed to `management-api-token-fetcher`
The `rest-token-fetcher` feature flag is renamed to `management-api-token-fetcher` to avoid confusement with other rest API fucntionalities in the SDK and this feature is specifically meant for the Mangement API. The `rest-token-fetcher` feature flag is still available in v0.5.0, but is deprecated and will be removed in v0.6.0. 

### Moved to `dsh_sdk::management_api`
The `RestTokenFetcher` logic is moved to the `dsh_sdk::management_api` module as this token fetcher is specifically meant for the Management API. The `RestTokenFetcher` struct is still available in v0.5.0, but is deprecated and will be removed in v0.6.0.

### `RestTokenFetcher` renamed to `ManagementApiTokenFetcher`
The `RestTokenFetcher` struct is renamed to `ManagementApiTokenFetcher` as this token fetcher is specifically meant for the Management API. The `RestTokenFetcher` struct is still available in v0.5.0, but is deprecated and will be removed in v0.6.0.

### `RestTokenFetcherBuilder` renamed to `ManagementApiTokenFetcherBuilder`
The `RestTokenFetcherBuilder` struct is renamed to `ManagementApiTokenFetcherBuilder` as thistoken fetcher builder is specifically meant for the Management API. The `RestTokenFetcherBuilder` struct is still available in v0.5.0, but is deprecated and will be removed in v0.6.0.

## DLQ
Breaking changes in the dead letter queue

### Moved to `dsh_sdk::utils::dlq`
As the `Dlq` is not a core part of the SDK nor DSH, it is moved to the `dsh_sdk::utils::dlq` module. This is to make the SDK more clear and future proof.

### `Properties` no longer input paramerer for `Dlq`
The `Properties` struct is not part of the input for the `Dlq` struct anymore. The `Dlq` depends on the `DshKafkaConfig` trait to get a configured Kafka client.

### Simplified usage of `Dlq`
The `Dlq` struct is simplified. To initiate and start the `Dlq` logic, you only have to call the `start` method with your `Shutdown` handle. This will return a `DlqChannel`, on this channel you can send messages to the DLQ. The `Dlq` will take care of the rest. See the [DLQ implementation example](https://github.com/kpn-dsh/dsh-sdk-platform-rs/blob/main/dsh_sdk/examples/dlq_implementation.rs) for reference.

### Importance of `DlqChannel` in the Graceful shutdown procedure
The `Dlq` will return a `DlqChannel` when `start` method is called. The `Dlq` will keep running till the moment `DlqChannel` is dropped and finished processing all messages. This also means that the `Shutdown` procedure will wait for the `Dlq` to finish processing all messages before the application is shut down. This is to make sure that **all** messages are properly processed before the application is shut down.

**NEVER** borrow the `DlqChannel` but provide the channel as owned to your processing logic and **NEVER** keep an owned version in main function, as this will result in a **deadlock**  and your application will never shut down. It is fine to start the `Dlq` in the main function, but make sure the `DlqChannel` is moved to your processing logic.