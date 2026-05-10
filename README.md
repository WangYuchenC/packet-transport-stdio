# packet-transport-stdio

Standard input/output transport plugin, implemented based on the `packet-transport` abstraction layer.

## Features

- Read from stdin
- Write to stdout
- Support hex format

## Configuration Options

Configuration options supported by `from_options`:

| Option | Description | Default |
|--------|-------------|---------|
| `format` | Data format (binary/hex/base64) | `binary` |

## Usage Example

```rust
use packet_transport::TransportRegistry;
use std::collections::HashMap;

// Register Stdio plugin
packet_transport_stdio::register_stdio();

// Create Stdio transport
let mut opts = HashMap::new();
opts.insert("format".to_string(), "binary".to_string());

let mut transport = TransportRegistry::global()
    .create_and_init("stdio", opts)
    .await?;

// Send data
transport.send(b"Hello Stdio").await?;
```

## Registration Function

Call `packet_transport_stdio::register_stdio()` to register the standard input/output transport plugin to the global `TransportRegistry`, with the registered name `"stdio"`.

## Related Projects

- [packet-transport](../packet-transport) — Transport abstraction layer

## License

MIT
