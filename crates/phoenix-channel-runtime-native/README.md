# phoenix-channel-runtime-native

[crates.io](https://crates.io/crates/phoenix-channel-runtime-native) · [docs.rs](https://docs.rs/phoenix-channel-runtime-native)

Native Tokio WebSocket transport for Phoenix Channels v2.

`NativeSocket` runs the managed client on a dedicated current-thread Tokio
runtime and exposes `Send + Sync` socket, channel, event, and Presence handles.

```rust,no_run
use phoenix_channel_client::ConnectionConfig;
use phoenix_channel_runtime_native::NativeSocket;
use serde_json::json;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let socket = NativeSocket::spawn(
        "wss://example.com/socket",
        ConnectionConfig::default().auth_token("token"),
    )?;
    socket.connect().await?;

    let channel = socket.channel("room:lobby", json!({})).await?;
    channel.join().await?;
    let response: serde_json::Value = channel
        .call_json("profile", &json!({"user_id": "123"}))
        .await?;
    println!("{response}");

    socket.shutdown().await?;
    Ok(())
}
```

For applications that already run a local task set, `NativeConnector` and
`NativeTimer` can instead be passed directly to `phoenix-channel-client`.
Transport options support custom headers, Rustls configuration, HTTP CONNECT
proxies, message limits, and TCP `nodelay`.

## TLS

`wss` connections use Rustls with the aws-lc-rs cryptographic provider. Unless
the application passes its own `rustls::ClientConfig` with
`NativeTransportOptions::tls_config`, the transport trusts the Mozilla root
certificates bundled by `webpki-roots` and offers the hybrid post-quantum key
exchange `X25519MLKEM768` first, falling back to classical groups for servers
that do not support it.

Which certificate authorities to trust, which protocol versions to allow, and
which key exchange groups to accept are application policy. Applications that
need a different policy, such as the operating system's trust store or a
private certificate authority, build a `ClientConfig` and pass it to
`tls_config`.

## License

MIT
