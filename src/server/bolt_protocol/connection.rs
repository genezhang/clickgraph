//! Bolt Connection Management
//!
//! This module handles individual Bolt protocol connections, including
//! version negotiation, message parsing, and connection lifecycle management.

use bytes::Bytes;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::time::{timeout, Duration};

use crate::executor::QueryExecutor;
use crate::packstream; // Our vendored packstream module

use super::errors::{BoltError, BoltResult};
use super::handler::BoltHandler;
use super::messages::{signatures, BoltChunk, BoltMessage, BoltValue};
use super::{BoltConfig, BoltContext, ConnectionState, SUPPORTED_VERSIONS};

/// Magic preamble for Bolt protocol
const BOLT_MAGIC_PREAMBLE: [u8; 4] = [0x60, 0x60, 0xB0, 0x17];

/// Maximum message size (64KB by default)
/// Reserved for future use when message size validation is implemented
#[allow(dead_code)]
const DEFAULT_MAX_MESSAGE_SIZE: usize = 65536;

/// Bolt connection handler
pub struct BoltConnection<S> {
    /// Underlying TCP stream
    stream: S,
    /// Connection context
    context: Arc<Mutex<BoltContext>>,
    /// Server configuration
    config: Arc<BoltConfig>,
    /// Message handler
    handler: BoltHandler,
}

impl<S> BoltConnection<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    /// Create a new Bolt connection
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        stream: S,
        context: Arc<Mutex<BoltContext>>,
        config: Arc<BoltConfig>,
        executor: Arc<dyn QueryExecutor>,
        security: Arc<crate::server::security::SecurityServices>,
        authenticator: Arc<super::auth::Authenticator>,
        schema_restore: Arc<crate::server::schema_registry::SchemaRestoreProgress>,
        peer_addr: String,
    ) -> Self {
        BoltConnection {
            stream,
            context: context.clone(),
            config: config.clone(),
            handler: BoltHandler::new(
                context,
                config,
                executor,
                security,
                authenticator,
                schema_restore,
                peer_addr,
            ),
        }
    }

    /// Handle the complete connection lifecycle
    pub async fn handle(mut self) -> BoltResult<()> {
        // Apply connection timeout
        let timeout_duration = Duration::from_secs(self.config.connection_timeout);

        timeout(timeout_duration, async {
            // Step 1: Perform handshake and version negotiation
            self.perform_handshake().await?;

            // Step 2: Handle messages until connection closes
            self.message_loop().await?;

            Ok::<(), BoltError>(())
        })
        .await
        .map_err(|_| BoltError::ConnectionTimeout {
            timeout_seconds: self.config.connection_timeout,
        })?
    }

    /// Perform Bolt protocol handshake and version negotiation
    async fn perform_handshake(&mut self) -> BoltResult<()> {
        // Read magic preamble (4 bytes)
        let mut preamble = [0u8; 4];
        self.stream.read_exact(&mut preamble).await?;

        if preamble != BOLT_MAGIC_PREAMBLE {
            return Err(BoltError::invalid_message(format!(
                "Invalid magic preamble: {:?}, expected: {:?}",
                preamble, BOLT_MAGIC_PREAMBLE
            )));
        }

        // Read client version preferences (4 versions * 4 bytes each = 16 bytes)
        let mut version_buffer = [0u8; 16];
        self.stream.read_exact(&mut version_buffer).await?;

        // Parse client versions (big-endian u32)
        let mut client_versions = Vec::new();
        for chunk in version_buffer.chunks_exact(4) {
            let version = u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
            if version != 0 {
                client_versions.push(version);
            }
        }

        // Log client version proposals
        log::info!("Client proposed {} Bolt versions:", client_versions.len());
        for (i, &version) in client_versions.iter().enumerate() {
            log::info!(
                "  [{}] {} (0x{:08X})",
                i,
                super::utils::version_to_string(version),
                version
            );
        }
        log::info!(
            "Server supports: {:?}",
            SUPPORTED_VERSIONS
                .iter()
                .map(|v| super::utils::version_to_string(*v))
                .collect::<Vec<_>>()
        );

        // Negotiate version
        let negotiated_version =
            super::utils::negotiate_version(&client_versions).ok_or_else(|| {
                BoltError::VersionNegotiationFailed {
                    client_versions: client_versions.clone(),
                    server_versions: SUPPORTED_VERSIONS.to_vec(),
                }
            })?;

        // Convert version to client's expected format before sending
        // Bolt 5.x uses swapped byte order: [reserved][range][minor][major]
        let version_to_send = if negotiated_version >= 0x00000500 {
            // Bolt 5.x: swap major/minor bytes
            let major = (negotiated_version >> 8) & 0xFF;
            let minor = negotiated_version & 0xFF;
            (minor << 8) | major // Swap to [00][00][minor][major]
        } else {
            // Bolt 4.x and earlier: use as-is
            negotiated_version
        };

        log::debug!(
            "Sending negotiated version: 0x{:08X} (internal: 0x{:08X})",
            version_to_send,
            negotiated_version
        );

        // Send negotiated version back to client
        self.stream
            .write_all(&version_to_send.to_be_bytes())
            .await?;
        self.stream.flush().await?;

        // Update context with negotiated version
        {
            let mut context = self
                .context
                .lock()
                .expect("connection context mutex is not poisoned");
            context.set_version(negotiated_version);
        }

        log::info!(
            "Bolt connection established with protocol version {}",
            super::utils::version_to_string(negotiated_version)
        );

        Ok(())
    }

    /// Main message processing loop
    async fn message_loop(&mut self) -> BoltResult<()> {
        loop {
            // Read next message
            let message = match self.read_message().await {
                Ok(msg) => msg,
                Err(BoltError::Io(ref e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    // Client disconnected gracefully
                    log::info!("Bolt client disconnected");
                    break;
                }
                Err(e) => return Err(e),
            };

            log::debug!("Received Bolt message: {}", message.type_name());

            // Process message and get response
            let responses = self.handler.handle_message(message).await?;

            // Send responses back to client
            for response in responses {
                self.send_message(response).await?;
            }

            // Check if we should close the connection
            {
                let context = self
                    .context
                    .lock()
                    .expect("connection context mutex is not poisoned");
                if matches!(context.state, ConnectionState::Failed) {
                    log::info!("Closing Bolt connection due to failed state");
                    break;
                }
            }
        }

        Ok(())
    }

    /// Read a single Bolt message from the stream
    async fn read_message(&mut self) -> BoltResult<BoltMessage> {
        let mut chunks = Vec::new();
        // Running total (not a rescan per chunk: 1-byte chunks would
        // make the size check quadratic in bandwidth received).
        let mut total_size: usize = 0;

        // Read chunks until we get an end marker
        loop {
            // Read chunk size (2 bytes, big-endian)
            let mut size_bytes = [0u8; 2];
            self.stream.read_exact(&mut size_bytes).await?;
            let chunk_size = u16::from_be_bytes(size_bytes);

            if chunk_size == 0 {
                // End of message marker
                break;
            }

            // Check message size limit
            if total_size + chunk_size as usize > self.config.max_message_size {
                return Err(BoltError::MessageTooLarge {
                    size: total_size + chunk_size as usize,
                    max_size: self.config.max_message_size,
                });
            }
            total_size += chunk_size as usize;

            // Read chunk data
            let mut chunk_data = vec![0u8; chunk_size as usize];
            self.stream.read_exact(&mut chunk_data).await?;

            chunks.push(BoltChunk::new(chunk_data));
        }

        // Combine all chunks into a single message buffer
        let mut message_data = Vec::new();
        for chunk in chunks {
            message_data.extend(chunk.data);
        }

        // Parse the message
        self.parse_message(message_data)
    }

    /// Send a Bolt message to the client
    async fn send_message(&mut self, message: BoltMessage) -> BoltResult<()> {
        log::debug!("Sending Bolt message: {}", message.type_name());

        // Serialize message to bytes
        let message_bytes = self.serialize_message(message)?;

        log::debug!("Serialized message size: {} bytes", message_bytes.len());

        // Split into chunks if necessary
        let chunks = self.create_chunks(message_bytes);

        // Send each chunk
        for chunk in chunks {
            // Write chunk size (2 bytes, big-endian)
            self.stream.write_all(&chunk.size.to_be_bytes()).await?;

            // Write chunk data
            if !chunk.data.is_empty() {
                self.stream.write_all(&chunk.data).await?;
            }
        }

        // Send end-of-message marker (chunk size 0)
        self.stream.write_all(&[0x00, 0x00]).await?;
        self.stream.flush().await?;

        Ok(())
    }

    /// Parse message bytes into a BoltMessage
    fn parse_message(&self, data: Vec<u8>) -> BoltResult<BoltMessage> {
        if data.is_empty() {
            return Err(BoltError::invalid_message("Empty message"));
        }

        // Convert to Bytes for neo4rs packstream
        let bytes = Bytes::from(data);

        // PackStream Bolt messages are structures: 0xB[size] [signature] [field1] [field2] ...
        // We need to manually parse the structure wrapper to get signature and fields

        let cursor = bytes.clone();
        if cursor.is_empty() {
            return Err(BoltError::invalid_message("Empty message data"));
        }

        // Read structure marker
        let marker = cursor[0];
        if (marker & 0xF0) != 0xB0 {
            return Err(BoltError::invalid_message(format!(
                "Expected structure marker (0xB0-0xBF), got 0x{:02X}",
                marker
            )));
        }

        let field_count = (marker & 0x0F) as usize;

        // Read signature (message type)
        if cursor.len() < 2 {
            return Err(BoltError::invalid_message("Missing signature byte"));
        }
        let signature = cursor[1];

        // Parse fields based on message type
        // For now, we'll deserialize the remaining bytes as a tuple/list
        // The actual field structure depends on the message type

        match signature {
            signatures::HELLO => {
                // HELLO has 1 field: extra metadata map
                // We expect: Structure(1) { map }
                if field_count != 1 {
                    return Err(BoltError::invalid_message(format!(
                        "HELLO expects 1 field, got {}",
                        field_count
                    )));
                }

                // Parse the metadata map from bytes[2..]
                let field_bytes = Bytes::from(cursor[2..].to_vec());
                let metadata: HashMap<String, Value> = packstream::from_bytes(field_bytes)
                    .map_err(|e| {
                        BoltError::invalid_message(format!("Failed to parse HELLO metadata: {}", e))
                    })?;

                Ok(BoltMessage::new(
                    signature,
                    vec![BoltValue::Json(Value::Object(serde_json::Map::from_iter(
                        metadata,
                    )))],
                ))
            }

            signatures::RUN => {
                // RUN has 2-3 fields: query string, parameters map, optional extra map
                if !(2..=3).contains(&field_count) {
                    return Err(BoltError::invalid_message(format!(
                        "RUN expects 2-3 fields, got {}",
                        field_count
                    )));
                }

                // Parse all fields from the remaining bytes
                let field_bytes = Bytes::from(cursor[2..].to_vec());

                // RUN is `query, parameters, extra` in Bolt 4.0+. The optional
                // 3rd `extra` map carries the selected database (`db`), tenant,
                // role, etc. — it MUST be parsed so database switching via the
                // Bolt protocol (Neo4j Browser's database dropdown, driver
                // `database=`) works. Parsing only the first two fields silently
                // dropped `db`, pinning every connection to the default schema.
                let values = if field_count == 3 {
                    let fields: (
                        String,
                        HashMap<String, serde_json::Value>,
                        HashMap<String, serde_json::Value>,
                    ) = packstream::from_bytes(field_bytes).map_err(|e| {
                        BoltError::invalid_message(format!("Failed to parse RUN fields: {:?}", e))
                    })?;
                    vec![
                        BoltValue::Json(Value::String(fields.0)), // query
                        BoltValue::Json(Value::Object(serde_json::Map::from_iter(fields.1))), // parameters
                        BoltValue::Json(Value::Object(serde_json::Map::from_iter(fields.2))), // extra (db/tenant/role)
                    ]
                } else {
                    let fields: (String, HashMap<String, serde_json::Value>) =
                        packstream::from_bytes(field_bytes).map_err(|e| {
                            BoltError::invalid_message(format!(
                                "Failed to parse RUN fields: {:?}",
                                e
                            ))
                        })?;
                    vec![
                        BoltValue::Json(Value::String(fields.0)), // query
                        BoltValue::Json(Value::Object(serde_json::Map::from_iter(fields.1))), // parameters
                    ]
                };

                Ok(BoltMessage::new(signature, values))
            }

            signatures::PULL => {
                // PULL has 1 field: extra metadata map with 'n' field
                if field_count != 1 {
                    return Err(BoltError::invalid_message(format!(
                        "PULL expects 1 field, got {}",
                        field_count
                    )));
                }

                // Parse the metadata map
                let field_bytes = Bytes::from(cursor[2..].to_vec());
                let metadata: HashMap<String, Value> = packstream::from_bytes(field_bytes)
                    .map_err(|e| {
                        BoltError::invalid_message(format!("Failed to parse PULL metadata: {}", e))
                    })?;

                Ok(BoltMessage::new(
                    signature,
                    vec![BoltValue::Json(Value::Object(serde_json::Map::from_iter(
                        metadata,
                    )))],
                ))
            }

            signatures::BEGIN => {
                // BEGIN has 1 field: extra metadata map, which may carry the
                // selected database (`db`) for an explicit transaction (the
                // Neo4j driver puts `database=` here for tx functions). Parse it
                // so extract_begin_database() can switch schemas; previously this
                // fell through to the empty-field default arm and `db` was lost.
                if field_count >= 1 {
                    let field_bytes = Bytes::from(cursor[2..].to_vec());
                    let metadata: HashMap<String, Value> = packstream::from_bytes(field_bytes)
                        .map_err(|e| {
                            BoltError::invalid_message(format!(
                                "Failed to parse BEGIN metadata: {}",
                                e
                            ))
                        })?;
                    Ok(BoltMessage::new(
                        signature,
                        vec![BoltValue::Json(Value::Object(serde_json::Map::from_iter(
                            metadata,
                        )))],
                    ))
                } else {
                    Ok(BoltMessage::new(signature, vec![]))
                }
            }

            signatures::LOGON => {
                // LOGON (Bolt 5.1+) has 1 field: the auth dictionary
                // (`scheme`/`principal`/`credentials`). It previously
                // fell through to the empty-field default arm, so the
                // credentials the driver sent were dropped and
                // `handle_logon` read an auth-less token — masked while
                // auth was disabled (the default-user fallback), fatal
                // the moment RBAC forces Bolt auth on (#1562). An
                // auth-less LOGON (0 fields) stays the empty message.
                if field_count >= 1 {
                    let field_bytes = Bytes::from(cursor[2..].to_vec());
                    let metadata: HashMap<String, Value> = packstream::from_bytes(field_bytes)
                        .map_err(|e| {
                            BoltError::invalid_message(format!("Failed to parse LOGON auth: {}", e))
                        })?;
                    Ok(BoltMessage::new(
                        signature,
                        vec![BoltValue::Json(Value::Object(serde_json::Map::from_iter(
                            metadata,
                        )))],
                    ))
                } else {
                    Ok(BoltMessage::new(signature, vec![]))
                }
            }

            _ => {
                // For other messages, create empty field list for now
                Ok(BoltMessage::new(signature, vec![]))
            }
        }
    }

    /// Serialize a BoltMessage to bytes
    fn serialize_message(&self, message: BoltMessage) -> BoltResult<Vec<u8>> {
        // Bolt messages are PackStream structures: 0xB[field_count] [signature] [field1] [field2] ...

        let mut bytes = Vec::new();

        // Special handling for RECORD messages
        // RECORD has structure: RECORD [field1, field2, ...] where array is a single LIST field
        if message.signature == signatures::RECORD {
            // Write structure marker (0xB1 - RECORD always has 1 field: the list)
            bytes.push(0xB1);
            bytes.push(message.signature);

            // Encode the fields as a packstream LIST
            let field_count = message.fields.len();
            if field_count <= 15 {
                bytes.push(0x90 | (field_count as u8)); // Tiny list
            } else if field_count <= 255 {
                bytes.push(0xD4); // LIST_8
                bytes.push(field_count as u8);
            } else if field_count <= 65535 {
                bytes.push(0xD5); // LIST_16
                bytes.extend_from_slice(&(field_count as u16).to_be_bytes());
            } else {
                bytes.push(0xD6); // LIST_32
                bytes.extend_from_slice(&(field_count as u32).to_be_bytes());
            }

            // Serialize each list element
            for field in message.fields {
                let field_bytes = match field {
                    BoltValue::Json(mut value) => {
                        super::messages::integers_exact_in_bolt(&mut value);
                        packstream::to_bytes(&value)
                            .map_err(|e| {
                                BoltError::invalid_message(format!(
                                    "Failed to serialize field: {:?}",
                                    e
                                ))
                            })?
                            .to_vec()
                    }
                    BoltValue::PackstreamBytes(bytes) => bytes,
                };
                bytes.extend_from_slice(&field_bytes);
            }

            return Ok(bytes);
        }

        // Standard message handling for non-RECORD messages
        let field_count = message.fields.len();

        if field_count > 15 {
            return Err(BoltError::invalid_message(format!(
                "Message has too many fields: {}. Maximum is 15 for tiny struct.",
                field_count
            )));
        }

        // Write structure marker (0xB0 | field_count)
        bytes.push(0xB0 | (field_count as u8));

        // Write signature
        bytes.push(message.signature);

        // Serialize each field using PackStream
        for field in message.fields {
            let field_bytes = match field {
                BoltValue::Json(value) => {
                    // Regular JSON value - serialize via packstream
                    packstream::to_bytes(&value)
                        .map_err(|e| {
                            BoltError::invalid_message(format!(
                                "Failed to serialize field: {:?}",
                                e
                            ))
                        })?
                        .to_vec()
                }
                BoltValue::PackstreamBytes(bytes) => {
                    // Already encoded as packstream - use directly
                    bytes
                }
            };
            bytes.extend_from_slice(&field_bytes);
        }

        Ok(bytes)
    }

    /// Split message bytes into chunks
    fn create_chunks(&self, data: Vec<u8>) -> Vec<BoltChunk> {
        const CHUNK_SIZE: usize = 65535; // Maximum chunk size

        let mut chunks = Vec::new();

        for chunk_data in data.chunks(CHUNK_SIZE) {
            chunks.push(BoltChunk::new(chunk_data.to_vec()));
        }

        chunks
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncRead, AsyncWrite};

    // Mock stream for testing
    struct MockStream {
        read_data: Vec<u8>,
        read_pos: usize,
        write_data: Vec<u8>,
    }

    impl MockStream {
        fn new(read_data: Vec<u8>) -> Self {
            MockStream {
                read_data,
                read_pos: 0,
                write_data: Vec::new(),
            }
        }
    }

    impl AsyncRead for MockStream {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let remaining = self.read_data.len() - self.read_pos;
            let to_read = std::cmp::min(buf.remaining(), remaining);

            if to_read == 0 {
                return Poll::Ready(Ok(()));
            }

            let data = &self.read_data[self.read_pos..self.read_pos + to_read];
            buf.put_slice(data);
            self.read_pos += to_read;

            Poll::Ready(Ok(()))
        }
    }

    impl AsyncWrite for MockStream {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<Result<usize, std::io::Error>> {
            self.write_data.extend_from_slice(buf);
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), std::io::Error>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), std::io::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn test_bolt_connection_creation() {
        use crate::executor::{ExecutorError, QueryExecutor};
        use async_trait::async_trait;
        use serde_json::Value;

        struct StubExecutor;
        #[async_trait]
        impl QueryExecutor for StubExecutor {
            async fn execute_json(
                &self,
                _sql: &str,
                _role: Option<&str>,
            ) -> Result<Vec<Value>, ExecutorError> {
                Ok(vec![])
            }
            async fn execute_text(
                &self,
                _sql: &str,
                _fmt: &str,
                _role: Option<&str>,
            ) -> Result<String, ExecutorError> {
                Ok(String::new())
            }
        }

        let stream = MockStream::new(vec![]);
        let context = Arc::new(Mutex::new(BoltContext::new()));
        let config = Arc::new(BoltConfig::default());
        let executor: Arc<dyn QueryExecutor> = Arc::new(StubExecutor);

        let _connection = BoltConnection::new(
            stream,
            context,
            config,
            executor,
            Arc::new(crate::server::security::SecurityServices::env_default()),
            // The old per-connection construction for the default config.
            Arc::new(super::super::auth::Authenticator::new(
                false,
                Some("brahmand".to_string()),
            )),
            Arc::new(crate::server::schema_registry::SchemaRestoreProgress::new()),
            "127.0.0.1:0".to_string(),
        );
        // Verify the connection is created without panics
    }

    /// #1562: a LOGON message's auth dictionary must survive parsing —
    /// it previously fell through `parse_message`'s default arm and was
    /// dropped, so `handle_logon` always read an auth-less token (the
    /// RBAC-forced Bolt auth this slice adds cannot work without it).
    #[test]
    fn logon_auth_dictionary_survives_parsing() {
        use crate::executor::{ExecutorError, QueryExecutor};
        use async_trait::async_trait;
        use serde_json::json;

        struct NoopExecutor;
        #[async_trait]
        impl QueryExecutor for NoopExecutor {
            async fn execute_json(
                &self,
                _sql: &str,
                _role: Option<&str>,
            ) -> Result<Vec<Value>, ExecutorError> {
                Ok(vec![])
            }
            async fn execute_text(
                &self,
                _sql: &str,
                _format: &str,
                _role: Option<&str>,
            ) -> Result<String, ExecutorError> {
                Ok(String::new())
            }
        }

        let connection = BoltConnection::new(
            MockStream::new(vec![]),
            Arc::new(Mutex::new(BoltContext::new())),
            Arc::new(BoltConfig::default()),
            Arc::new(NoopExecutor) as Arc<dyn QueryExecutor>,
            Arc::new(crate::server::security::SecurityServices::env_default()),
            Arc::new(super::super::auth::Authenticator::new(
                false,
                Some("brahmand".to_string()),
            )),
            Arc::new(crate::server::schema_registry::SchemaRestoreProgress::new()),
            "127.0.0.1:0".to_string(),
        );
        let wire = connection
            .serialize_message(BoltMessage::new(
                signatures::LOGON,
                vec![BoltValue::Json(json!({
                    "scheme": "basic",
                    "principal": "carol",
                    "credentials": "carol-pw",
                }))],
            ))
            .expect("LOGON serializes");
        let parsed = connection.parse_message(wire).expect("LOGON parses");
        assert_eq!(parsed.signature, signatures::LOGON);
        let auth = parsed.extract_logon_auth().expect("auth dictionary parsed");
        assert_eq!(auth["principal"], json!("carol"));
        assert_eq!(auth["scheme"], json!("basic"));
    }

    /// #1516: a `UInt64` above `i64::MAX` is sent as the string of its
    /// digits (the encoder wrapped it to a negative Integer).
    #[tokio::test]
    async fn a_record_field_above_i64_is_its_digits() {
        use crate::executor::{ExecutorError, QueryExecutor};
        use async_trait::async_trait;
        use serde_json::{json, Value};

        struct NoExecutor;
        #[async_trait]
        impl QueryExecutor for NoExecutor {
            async fn execute_json(
                &self,
                _sql: &str,
                _role: Option<&str>,
            ) -> Result<Vec<Value>, ExecutorError> {
                Ok(vec![])
            }
            async fn execute_text(
                &self,
                _sql: &str,
                _fmt: &str,
                _role: Option<&str>,
            ) -> Result<String, ExecutorError> {
                Ok(String::new())
            }
        }
        let connection = BoltConnection::new(
            MockStream::new(vec![]),
            Arc::new(Mutex::new(BoltContext::new())),
            Arc::new(BoltConfig::default()),
            Arc::new(NoExecutor) as Arc<dyn QueryExecutor>,
            Arc::new(crate::server::security::SecurityServices::env_default()),
            Arc::new(super::super::auth::Authenticator::new(
                false,
                Some("brahmand".to_string()),
            )),
            Arc::new(crate::server::schema_registry::SchemaRestoreProgress::new()),
            "127.0.0.1:0".to_string(),
        );
        let encoded = |value: Value| {
            connection
                .serialize_message(BoltMessage::new(
                    signatures::RECORD,
                    vec![BoltValue::Json(value)],
                ))
                .expect("serialize")
        };
        let digits = "18446744073709551615";
        // The field is a string: STRING_8 (0xD0), its length, its digits.
        let mut expected = vec![0xD0, digits.len() as u8];
        expected.extend_from_slice(digits.as_bytes());
        let bytes = encoded(json!(u64::MAX));
        assert!(
            bytes.windows(expected.len()).any(|w| w == expected),
            "{bytes:02X?}"
        );
        // ... also inside a list and a map; and i64::MAX stays an Integer.
        let nested = encoded(json!({ "a": [u64::MAX, 9223372036854775808u64] }));
        assert!(
            nested.windows(expected.len()).any(|w| w == expected),
            "{nested:02X?}"
        );
        let max = encoded(json!(i64::MAX));
        assert!(max.contains(&0xCB), "{max:02X?}");
    }

    #[test]
    fn test_chunk_creation() {
        let data = vec![1, 2, 3, 4, 5];
        let chunk = BoltChunk::new(data.clone());
        assert_eq!(chunk.data, data);
        assert_eq!(chunk.size, 5);
    }

    #[test]
    fn test_magic_preamble() {
        assert_eq!(BOLT_MAGIC_PREAMBLE, [0x60, 0x60, 0xB0, 0x17]);
    }
}
