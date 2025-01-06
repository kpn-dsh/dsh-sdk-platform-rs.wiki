As per V0.5.0 the SDK has some major changes, including some feature flag changes.

## TL;DR
Most commonly used way of the SDK is to create a properly configured RDKafka consumer.
In v0.5.X the re-export of RDKafka is removed and the way to get a configured client is changed.

cargo.toml
```toml
[dependencies]
dsh_sdk = { version = "0.5" }
rdkafka = { version =  "0.37", features = ["cmake-build", "ssl-vendored"] }
```
Your code (you mignt need to run "cargo update" to fix RDKafka conflict, as rdkafka 0.36.X can be cached)
```Rust
use dsh_sdk::DshKafkaConfig;
use rdkafka::consumer::StreamConsumer;
use rdkafka::producer::FutureProducer;
use rdkafka::ClientConfig;

fn main() {
    // Per v0.5.X
    let consumer: StreamConsumer = ClientConfig::new().set_dsh_consumer_config().create().unwrap();
    let producer: FutureProducer = ClientConfig::new().set_dsh_producer_config().create().unwrap();

    // Deprecated since v0.5.0 (old way of getting a configured configured client)
    let dsh_properties = dsh_sdk::Properties::get();
    let consumer: StreamConsumer = dsh_properties.consumer_rdkafka_config().create().unwrap();
    let producer: FutureProducer = dsh_properties.producer_rdkafka_config().create().unwrap();
}
```

## Changed feature flags

The features flags are changed to avoid confusion and to make it more future proof.

| **feature** | Default flag v0.5.0 | Default flag v0.4.0 | Flag Removed | **remark** | 
| --- | --- | --- | --- | --- |
| `bootstrap` | ✅ | ✅ | | | No changes |
| `kafka` | ✅ | | | New feature flag, contains DshKafkaConfig trait |
| `rdkafka-config ` | ✅ |  | | New feature flag, DshKafkaConfig implementation for RDkafka |
| `schema-store` | | | | New feature flag, Client to interact with schema store |
| `management-api-token-fetcher` | | | | Replacement for `rest-token-fetcher`, renamed as this is name makes more sense |
| `dlq` | | | | No changes |
| `graceful-shutdown` | | ✅ | | |
| `metrics` | | ✅ | | |
| `rdkafka-ssl` | | ✅ | **yes** | Public re-export removed, rdkafka needs to be imported by yourself! |
| `rdkafka-ssl-vendored` | | | **yes** | Public re-export removed, rdkafka needs to be imported by yourself! |
| `rest-token-fetcher` | | | **yes** | Renamed to `management-api-token-fetcher` |
| `mqtt-token-fetcher` | | | **yes** | Renamed to  `protocol-token-fetcher` |
