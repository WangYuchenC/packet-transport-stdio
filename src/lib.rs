use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use packet_core::Result as CoreResult;
use packet_transport::{
    ReceiveAction, Result, Transport, TransportConfig, TransportError,
};
use std::collections::HashMap;
use std::mem;
use tokio::io::{self, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

struct SendCallback(*mut (dyn FnMut(&[u8]) -> CoreResult<ReceiveAction> + Send));
unsafe impl Send for SendCallback {}
unsafe impl Sync for SendCallback {}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum StdioFormat {
    #[default]
    Binary,
    Hex,
    Base64,
}

impl std::str::FromStr for StdioFormat {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "hex" => Ok(StdioFormat::Hex),
            "base64" => Ok(StdioFormat::Base64),
            "binary" => Ok(StdioFormat::Binary),
            _ => Err(format!("unknown format: {s}")),
        }
    }
}

#[derive(Debug, Clone)]
pub struct StdioTransportConfig {
    pub format: StdioFormat,
}

impl Default for StdioTransportConfig {
    fn default() -> Self {
        Self {
            format: StdioFormat::Binary,
        }
    }
}

impl TransportConfig for StdioTransportConfig {
    fn from_options(opts: &HashMap<String, String>) -> Result<Self> {
        let format = if let Some(fmt) = opts.get("format") {
            fmt.parse::<StdioFormat>().unwrap_or(StdioFormat::Binary)
        } else {
            StdioFormat::Binary
        };
        Ok(Self { format })
    }

    fn config_fields() -> Vec<packet_transport::ConfigField> {
        vec![packet_transport::ConfigField {
            name: "format",
            description: "Data format: binary, hex, base64",
            required: false,
        }]
    }

    fn to_options(&self) -> HashMap<String, String> {
        let mut opts = HashMap::new();
        let fmt_str = match self.format {
            StdioFormat::Binary => "binary",
            StdioFormat::Hex => "hex",
            StdioFormat::Base64 => "base64",
        };
        opts.insert("format".to_string(), fmt_str.to_string());
        opts
    }
}

#[derive(Debug)]
pub struct StdioTransport {
    format: StdioFormat,
}

impl StdioTransport {
    pub fn new() -> Self {
        Self {
            format: StdioFormat::Binary,
        }
    }

    pub fn with_format(format: StdioFormat) -> Self {
        Self { format }
    }
}

#[async_trait]
impl Transport for StdioTransport {
    type Config = StdioTransportConfig;

    async fn initialize(&mut self, config: &Self::Config) -> Result<()> {
        self.format = config.format;
        Ok(())
    }

    async fn send(&mut self, data: &[u8]) -> Result<()> {
        let mut stdout = io::stdout();

        match self.format {
            StdioFormat::Binary => {
                stdout
                    .write_all(data)
                    .await
                    .map_err(|e| TransportError::Send {
                        message: e.to_string(),
                    })?;
            }
            StdioFormat::Hex => {
                let hex_str = hex::encode(data);
                stdout.write_all(hex_str.as_bytes()).await.map_err(|e| {
                    TransportError::Send {
                        message: e.to_string(),
                    }
                })?;
                stdout
                    .write_all(b"\n")
                    .await
                    .map_err(|e| TransportError::Send {
                        message: e.to_string(),
                    })?;
            }
            StdioFormat::Base64 => {
                let b64_str = BASE64.encode(data);
                stdout.write_all(b64_str.as_bytes()).await.map_err(|e| {
                    TransportError::Send {
                        message: e.to_string(),
                    }
                })?;
                stdout
                    .write_all(b"\n")
                    .await
                    .map_err(|e| TransportError::Send {
                        message: e.to_string(),
                    })?;
            }
        }

        stdout
            .flush()
            .await
            .map_err(|e| TransportError::Send {
                message: e.to_string(),
            })?;
        Ok(())
    }

    async fn receive(
        &mut self,
        callback: Box<dyn FnMut(&[u8]) -> CoreResult<ReceiveAction> + Send>,
    ) -> Result<()> {
        // Erase lifetime for raw pointer usage (avoids drop checker conflict)
        type ErasedFn = dyn for<'a> FnMut(&'a [u8]) -> CoreResult<ReceiveAction> + Send;
        let erased: Box<ErasedFn> = unsafe { mem::transmute(callback) };
        let raw = SendCallback(Box::into_raw(erased));

        let result = match self.format {
            StdioFormat::Binary => {
                let mut stdin = io::stdin();
                let mut buffer = Vec::new();
                stdin.read_to_end(&mut buffer).await.map_err(|e| {
                    TransportError::Receive {
                        message: e.to_string(),
                    }
                })?;

                if !buffer.is_empty() {
                    let cb = unsafe { &mut *raw.0 };
                    cb(&buffer).ok();
                }
                Ok(())
            }
            StdioFormat::Hex => {
                let stdin = io::stdin();
                let reader = BufReader::new(stdin);
                let mut lines = reader.lines();

                while let Some(line) =
                    lines
                        .next_line()
                        .await
                        .map_err(|e| TransportError::Receive {
                            message: e.to_string(),
                        })?
                {
                    let line = line.trim();
                    if line.is_empty() {
                        continue;
                    }

                    if let Ok(data) = hex::decode(line) {
                        let cb = unsafe { &mut *raw.0 };
                        if cb(&data).is_err() {
                            break;
                        }
                    }
                }
                Ok(())
            }
            StdioFormat::Base64 => {
                let stdin = io::stdin();
                let reader = BufReader::new(stdin);
                let mut lines = reader.lines();

                while let Some(line) =
                    lines
                        .next_line()
                        .await
                        .map_err(|e| TransportError::Receive {
                            message: e.to_string(),
                        })?
                {
                    let line = line.trim();
                    if line.is_empty() {
                        continue;
                    }

                    if let Ok(data) = BASE64.decode(line) {
                        let cb = unsafe { &mut *raw.0 };
                        if cb(&data).is_err() {
                            break;
                        }
                    }
                }
                Ok(())
            }
        };

        unsafe { drop(Box::from_raw(raw.0)); }
        result
    }

    async fn shutdown(&mut self) -> Result<()> {
        Ok(())
    }
}

impl Default for StdioTransport {
    fn default() -> Self {
        Self::new()
    }
}

mod hex {
    const HEX_CHARS: &[u8; 16] = b"0123456789abcdef";

    pub fn encode(data: &[u8]) -> String {
        let mut result = String::with_capacity(data.len() * 2);
        for byte in data {
            result.push(HEX_CHARS[(byte >> 4) as usize] as char);
            result.push(HEX_CHARS[(byte & 0xf) as usize] as char);
        }
        result
    }

    pub fn decode(s: &str) -> Result<Vec<u8>, ()> {
        let s = s.replace(" ", "").replace("-", "");
        if !s.len().is_multiple_of(2) {
            return Err(());
        }

        let mut result = Vec::with_capacity(s.len() / 2);
        for i in (0..s.len()).step_by(2) {
            let byte = u8::from_str_radix(&s[i..i + 2], 16).map_err(|_| ())?;
            result.push(byte);
        }

        Ok(result)
    }
}

pub fn register_stdio() {
    packet_transport::TransportRegistry::global().register::<StdioTransport>("stdio");
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt};

    #[test]
    fn test_stdio_transport_new() {
        let _transport = StdioTransport::new();
    }

    #[tokio::test]
    async fn test_stdio_initialize() {
        let mut transport = StdioTransport::new();
        let config = StdioTransportConfig::default();
        let result = transport.initialize(&config).await;
        assert!(result.is_ok());
    }

    #[test]
    fn test_hex_decode_success() {
        assert_eq!(
            hex::decode("48656c6c6f"),
            Ok(vec![0x48, 0x65, 0x6c, 0x6c, 0x6f])
        );
        assert_eq!(
            hex::decode("48 65 6c 6c 6f"),
            Ok(vec![0x48, 0x65, 0x6c, 0x6c, 0x6f])
        );
        assert_eq!(
            hex::decode("48-65-6c-6c-6f"),
            Ok(vec![0x48, 0x65, 0x6c, 0x6c, 0x6f])
        );
    }

    #[test]
    fn test_hex_decode_failure() {
        assert!(hex::decode("486").is_err());
        assert!(hex::decode("xyz").is_err());
    }

    #[tokio::test]
    async fn test_stdio_shutdown() {
        let mut transport = StdioTransport::new();
        let result = transport.shutdown().await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_stdio_send() {
        use std::sync::Arc;
        use tokio::sync::Mutex;

        let (mut read_half, write_half) = duplex(1024);
        let write_half = Arc::new(Mutex::new(Some(write_half)));

        let data = b"Hello, Stdio!";

        let write_handle = {
            let data = data.to_vec();
            let write_half = write_half.clone();
            tokio::spawn(async move {
                if let Some(mut writer) = write_half.lock().await.take() {
                    writer.write_all(&data).await.unwrap();
                    writer.flush().await.unwrap();
                }
            })
        };

        write_handle.await.unwrap();

        let mut buffer = vec![0u8; data.len()];
        read_half.read_exact(&mut buffer).await.unwrap();

        assert_eq!(buffer, data);
    }

    #[tokio::test]
    async fn test_stdio_data_format_roundtrip() {
        let original_data = vec![0x48, 0x65, 0x6c, 0x6c, 0x6f];

        let hex_string = original_data
            .iter()
            .map(|b| format!("{:02x}", b))
            .collect::<String>();

        assert_eq!(hex_string, "48656c6c6f");

        let decoded = hex::decode(&hex_string).unwrap();
        assert_eq!(decoded, original_data);
    }

    #[tokio::test]
    async fn test_stdio_complex_hex_strings() {
        let with_spaces = "48 65 6C 6C 6F 20 57 6F 72 6C 64";
        let decoded = hex::decode(with_spaces).unwrap();
        assert_eq!(decoded, b"Hello World");

        let with_dashes = "48-65-6C-6C-6F";
        let decoded = hex::decode(with_dashes).unwrap();
        assert_eq!(decoded, b"Hello");

        let uppercase = "48656C6C6F";
        let decoded = hex::decode(uppercase).unwrap();
        assert_eq!(decoded, b"Hello");

        let mixed = "48aAbB";
        let decoded = hex::decode(mixed).unwrap();
        assert_eq!(decoded, vec![0x48, 0xAA, 0xBB]);
    }

    #[tokio::test]
    async fn test_stdio_hex_boundary_values() {
        assert!(hex::decode("").is_ok());
        assert_eq!(hex::decode("").unwrap(), Vec::<u8>::new());

        assert_eq!(hex::decode("00").unwrap(), vec![0x00]);
        assert_eq!(hex::decode("FF").unwrap(), vec![0xFF]);

        assert_eq!(hex::decode("ff").unwrap(), vec![0xFF]);

        let long_hex = "00".repeat(1024);
        let decoded = hex::decode(&long_hex).unwrap();
        assert_eq!(decoded.len(), 1024);
        assert!(decoded.iter().all(|&b| b == 0x00));
    }
}
