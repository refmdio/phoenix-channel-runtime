import Config

port = String.to_integer(System.get_env("PORT", "4055"))

config :logger, level: :warning

# When TLS_PORT is set, the endpoint also serves TLS 1.3 and accepts only the
# hybrid post-quantum key exchange group X25519MLKEM768.
https =
  case System.get_env("TLS_PORT") do
    nil ->
      false

    tls_port ->
      [
        ip: {127, 0, 0, 1},
        port: String.to_integer(tls_port),
        certfile: System.fetch_env!("TLS_CERTFILE"),
        keyfile: System.fetch_env!("TLS_KEYFILE"),
        thousand_island_options: [
          transport_options: [versions: [:"tlsv1.3"], supported_groups: [:x25519mlkem768]]
        ]
      ]
  end

config :phoenix_channel_fixture, PhoenixChannelFixture.Endpoint,
  adapter: Bandit.PhoenixAdapter,
  http: [ip: {127, 0, 0, 1}, port: port],
  https: https,
  pubsub_server: PhoenixChannelFixture.PubSub,
  secret_key_base: String.duplicate("phoenix-channel-runtime-e2e-", 3),
  server: true,
  url: [host: "localhost"]
