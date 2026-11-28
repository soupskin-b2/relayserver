use std::{sync::Arc, time::Duration};

use backon::ExponentialBuilder;
use futures::{SinkExt, StreamExt};
use nix::sys::utsname::uname;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::{
    net::TcpStream,
    select,
    sync::Mutex,
    task::JoinHandle,
    time::{self, Instant},
};
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};

use crate::{
    base64_encode,
    c::mg_copy_answer_rs,
    error::RelayError,
    nac::generate_validation_data,
    util::{Resource, ResourceManager},
};

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// How often we ping the server (it answers each ping with a pong).
const PING_INTERVAL: Duration = Duration::from_secs(60);
/// Hearing nothing at all (not even a pong) for this long means the connection is dead, e.g.
/// the server dropped it while the iPhone slept, and we reconnect instead of waiting on it.
const READ_TIMEOUT: Duration = Duration::from_secs(150);
/// Connecting and the register exchange.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// One validation-data request; the server gives up after 60 s.
const VALIDATION_TIMEOUT: Duration = Duration::from_secs(45);

#[derive(Deserialize, Serialize, Clone)]
pub struct RelayState {
    pub code: String,
    pub secret: String,
}

pub struct RelayResource {
    pub url: Mutex<String>,
    pub state: Mutex<Option<RelayState>>,
}

#[derive(Serialize, Deserialize)]
pub struct RelayVersions {
    hardware_version: String,
    software_name: String,
    software_version: String,
    software_build_id: String,
    unique_device_id: String,
    serial_number: String,
}

/// A message from the server. Loose on purpose: anything we don't understand is logged and
/// skipped rather than taken as a reason to stop.
#[derive(Deserialize)]
struct IncomingCommand {
    command: String,
    #[serde(default)]
    id: Option<u64>,
    #[serde(default)]
    data: Option<Value>,
}

fn text_message(value: Value) -> Message {
    Message::Text(value.to_string())
}

fn response(id: u64, data: Value) -> Message {
    text_message(json!({ "command": "response", "id": id, "data": data }))
}

/// The error form the registration relay passes on to its client (`{"error": "..."}`).
fn error_response(id: u64, error: &str) -> Message {
    response(id, json!({ "error": error }))
}

/// The next text frame, skipping control frames; an error if the connection ends first.
async fn next_text(ws: &mut WsStream) -> Result<String, RelayError> {
    loop {
        match ws.next().await {
            None => return Err(RelayError::Closed),
            Some(Err(e)) => return Err(e.into()),
            Some(Ok(Message::Text(text))) => return Ok(text),
            Some(Ok(Message::Close(_))) => return Err(RelayError::Closed),
            Some(Ok(_)) => continue,
        }
    }
}

pub type Relay = Arc<ResourceManager<RelayResource>>;

impl Resource for RelayResource {
    async fn generate(self: &Arc<Self>) -> Result<JoinHandle<()>, RelayError> {
        let url = self.url.lock().await.clone();
        let mut ws_stream = match time::timeout(CONNECT_TIMEOUT, connect_async(&url)).await {
            Ok(result) => result?.0,
            Err(_) => return Err(RelayError::ResourceTimeout),
        };

        let mut state = self.state.lock().await;

        let data = match &*state {
            Some(s) => json!({ "code": s.code, "secret": s.secret }),
            None => json!({}),
        };
        ws_stream
            .send(text_message(
                json!({ "command": "register", "id": null, "data": data }),
            ))
            .await?;

        let reply = match time::timeout(CONNECT_TIMEOUT, next_text(&mut ws_stream)).await {
            Ok(result) => result?,
            Err(_) => return Err(RelayError::ResourceTimeout),
        };
        let reply: IncomingCommand = serde_json::from_str(&reply)?;
        let code: RelayState = match reply.data {
            Some(data) => serde_json::from_value(data).map_err(|e| {
                RelayError::Protocol(format!("register reply has no code/secret: {e}"))
            })?,
            None => {
                return Err(RelayError::Protocol(
                    "register reply has no data".to_string(),
                ))
            }
        };

        log!("relay connected");

        *state = Some(code);

        Ok(tokio::spawn(async move {
            match RelayResource::poll(ws_stream).await {
                Ok(_) => {
                    log!("connection ended; reconnecting");
                }
                Err(err) => {
                    log!("connection error {err}; reconnecting");
                }
            }
        }))
    }
}

fn version_info() -> Result<Value, String> {
    let uts = uname().map_err(|e| format!("uname failed: {e}"))?;
    let versions = RelayVersions {
        hardware_version: uts.machine().to_string_lossy().into_owned(),
        software_name: "iPhone OS".to_string(),
        software_version: mg_copy_answer_rs("ProductVersion").unwrap_or_default(),
        software_build_id: mg_copy_answer_rs("BuildVersion").unwrap_or_default(),
        unique_device_id: mg_copy_answer_rs("UniqueDeviceID").unwrap_or_default(),
        serial_number: mg_copy_answer_rs("SerialNumber").unwrap_or_default(),
    };
    Ok(json!({ "versions": versions }))
}

async fn validation_data() -> Result<Value, String> {
    log!("Generating validation data!");
    match time::timeout(VALIDATION_TIMEOUT, generate_validation_data()).await {
        Ok(Ok(data)) => {
            log!("Sent validation data!");
            Ok(json!({ "data": base64_encode(&data) }))
        }
        Ok(Err(e)) => Err(format!("validation data failed: {e}")),
        Err(_) => Err(format!(
            "validation data timed out after {}s",
            VALIDATION_TIMEOUT.as_secs()
        )),
    }
}

impl RelayResource {
    async fn poll(mut ws_stream: WsStream) -> Result<(), RelayError> {
        let mut next_ping = Instant::now() + PING_INTERVAL;
        let mut last_rx = Instant::now();
        loop {
            select! {
                msg = ws_stream.next() => {
                    let msg = match msg {
                        None => return Err(RelayError::Closed),
                        Some(Err(e)) => return Err(e.into()),
                        Some(Ok(msg)) => msg,
                    };
                    last_rx = Instant::now();
                    match msg {
                        Message::Text(text) => RelayResource::handle_text(&mut ws_stream, &text).await?,
                        Message::Close(_) => {
                            log!("server closed the connection");
                            return Ok(());
                        }
                        // tungstenite answers pings by itself
                        Message::Ping(_) | Message::Pong(_) => {},
                        _ => log!("ignoring unexpected frame"),
                    }
                },
                _ = time::sleep_until(next_ping) => {
                    if last_rx.elapsed() >= READ_TIMEOUT {
                        log!("nothing from the server for {}s; reconnecting", last_rx.elapsed().as_secs());
                        return Ok(());
                    }
                    ws_stream.send(text_message(json!({ "command": "ping", "id": null, "data": null }))).await?;
                    next_ping = Instant::now() + PING_INTERVAL;
                }
            }
        }
    }

    /// Handles one server message. Only a failure to write to the connection is an error;
    /// anything wrong with the message itself is logged and, if it expects one, answered.
    async fn handle_text(ws_stream: &mut WsStream, text: &str) -> Result<(), RelayError> {
        let command: IncomingCommand = match serde_json::from_str(text) {
            Ok(command) => command,
            Err(e) => {
                log!("ignoring malformed relay message: {e}");
                return Ok(());
            }
        };

        match command.command.as_str() {
            "pong" => return Ok(()),
            "ping" => {
                ws_stream
                    .send(text_message(
                        json!({ "command": "pong", "id": command.id, "data": null }),
                    ))
                    .await?;
                return Ok(());
            }
            _ => {}
        }
        let Some(id) = command.id else {
            log!("ignoring relay request without an id");
            return Ok(());
        };
        let result = match command.command.as_str() {
            "get-version-info" => version_info(),
            "get-validation-data" => validation_data().await,
            _ => Err("unknown relay command".to_string()),
        };
        let reply = match result {
            Ok(data) => response(id, data),
            Err(e) => {
                log!("relay request failed: {e}");
                error_response(id, &e)
            }
        };
        ws_stream.send(reply).await?;
        Ok(())
    }

    pub fn new(url: String, state: Option<RelayState>) -> Relay {
        let resource = RelayResource {
            url: Mutex::new(url),
            state: Mutex::new(state),
        };

        ResourceManager::new(
            Arc::new(resource),
            ExponentialBuilder::default()
                .with_max_delay(Duration::from_secs(30))
                .with_max_times(usize::MAX),
            None,
        )
    }
}
