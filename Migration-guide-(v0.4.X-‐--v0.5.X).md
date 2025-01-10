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

| **Feature** | **Default feature v0.5.0** | **Default feature v0.4.0** | **Feature Removed** | **Remark** | 
| --- | --- | --- | --- | --- |
| `bootstrap` | ✅ | ✅ | | | |
| `kafka` | ✅ | | | New feature flag, contains DshKafkaConfig trait |
| `rdkafka-config ` | ✅ |  | | New feature flag, DshKafkaConfig implementation for RDkafka |
| `schema-store` | | | | New feature flag, Client to interact with schema store |
| `management-api-token-fetcher` | | | | Replacement for `rest-token-fetcher`, renamed as this is name makes more sense |
| `protocol-token-fetcher` | | | | Replacement for `mqtt-token-fetcher`, renamed as this token fetcher is also used for HTTP protocol |
| `dlq` | | | | |
| `graceful-shutdown` | | ✅ | | |
| `metrics` | | ✅ | | |
| `rdkafka-ssl` | | ✅ | **yes** | Public re-export removed, rdkafka needs to be imported by yourself! |
| `rdkafka-ssl-vendored` | | | **yes** | Public re-export removed, rdkafka needs to be imported by yourself! |
| `rest-token-fetcher` | | | **yes** | Renamed to `management-api-token-fetcher` |
| `mqtt-token-fetcher` | | | **yes** | Renamed to  `protocol-token-fetcher` |

# API Changes


## `DshKafkaConfig` trait added
The `DshKafkaConfig` trait is added to have an abstract way of getting a configured Kafka client. The trait falls under the `kafka` feature flag. 

### Rdkafka implementation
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

## `Properties` renamed to `Dsh`
The `Properties` struct is renamed to  `Dsh` as this makes more sense. Some of the methods are deprecated and moved to other parts in the API.

### New methods
- `self.kafka_config()` returns a `KafkaConfig` struct with all the Kafka configuration options

### Deprecated methods
- `self.consumer_rdkafka_config` is deprecated, see [Rdkafka implementation](#rdkafka-implementation) on how to get a configured Kafka client
- `self.producer_rdkafka_config` is deprecated, see [Rdkafka implementation](#rdkafka-implementation) on how to get a configured Kafka client
- `self.kafka_brokers()` moved to `self.kafka_config().kafka_brokers()` and is part of `kafka` feature flag 
- `self.kafka_group_id()` moved and renamed to `self.kafka_config().group_id()` and is part of `kafka` feature flag
- `self.kafka_auto_commit()` moved and renamed to `self.kafka_config().auto_commit()` and is part of `kafka` feature flag
- `self.kafka_auto_offset_reset()` moved and renamed to `self.kafka_config().auto_offset_reset()` and is part of `kafka` feature flag


## RDkafka re-export removed
The re-export of RDkafka is removed as well as the `rdkadka-ssl` and `rdkafka-ssl-vendored` feature flags. The reason for this is that the re-export of RDkafka caused breaking changes and limited the user in avaiable options. As deprecation warnings are not shown for re-exported functions, the re-export is removed already in v0.5.X. 

### rdkadka-ssl
If you were using the `rdkafka-ssl` feature flag, this will be the equivelant in v0.5.0
```toml
dsh_sdk = { version = "0.5", features = ["rdkafka-config"] , default-features = false }
rdkafka = { version =  "0.37", features = ["cmake-build", "ssl"] }
```

### rdkafka-ssl-vendored
```toml
dsh_sdk = { version = "0.5", features = ["rdkafka-config"] , default-features = false }
rdkafka = { version =  "0.37", features = ["cmake-build", "ssl-vendored"] }
```