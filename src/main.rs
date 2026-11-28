mod c;
mod error;
#[macro_use]
mod log;
mod nac;
mod relay;
mod util;

use std::sync::Arc;

use base64::engine::general_purpose;
use base64::Engine;
use relay::{Relay, RelayResource, RelayState};
use serde::{Deserialize, Serialize};
use tokio::{fs, sync::broadcast};

pub fn base64_encode(data: &[u8]) -> String {
    general_purpose::STANDARD.encode(data)
}

fn default_keep_awake() -> bool {
    true
}

#[derive(Serialize, Deserialize)]
struct RelayConfig {
    url: String,
    state: Option<RelayState>,
    /// Hold a power assertion so the iPhone doesn't idle-sleep (and drop Wi-Fi) while
    /// unplugged, which leaves the relay unreachable until something wakes it.
    #[serde(default = "default_keep_awake")]
    keep_awake: bool,
}

impl RelayConfig {
    async fn from_relay(relay: &Relay, keep_awake: bool) -> RelayConfig {
        RelayConfig {
            url: relay.url.lock().await.clone(),
            state: relay.state.lock().await.clone(),
            keep_awake,
        }
    }
}

/// Keeps the system out of idle sleep for as long as this process runs (powerd drops the
/// assertion when we exit). The screen still turns off.
fn keep_awake() {
    for assertion_type in ["PreventUserIdleSystemSleep", "NoIdleSleepAssertion"] {
        match c::power_assert_rs(
            assertion_type,
            "relayserver: stay reachable for registration requests",
        ) {
            Ok(id) => {
                log!("holding power assertion {assertion_type} (id {id})");
                return;
            }
            Err(ret) => log!(
                "power assertion {assertion_type} failed: IOReturn 0x{:x}",
                ret as u32
            ),
        }
    }
    log!("could not keep the iPhone awake; the relay may be unreachable while it sleeps");
}

#[tokio::main]
async fn main() {
    log::trim_log();
    let config_path = "config.json";

    let mut config: Option<RelayConfig> = None;
    match fs::read_to_string(config_path).await {
        Ok(read) => match serde_json::from_str(&read) {
            Ok(item) => config = Some(item),
            Err(e) => log!("ignoring unreadable {config_path}: {e}"),
        },
        Err(e) => log!("no {config_path} ({e}); using defaults"),
    }

    let keep_awake_enabled = config.as_ref().map(|c| c.keep_awake).unwrap_or(true);
    log!("relayserver starting (keep_awake={keep_awake_enabled})");
    if keep_awake_enabled {
        keep_awake();
    }

    let url = config
        .as_ref()
        .map(|i| i.url.clone())
        .unwrap_or_else(|| "wss://registration-relay.beeper.com/api/v1/provider".to_string());
    let relay = RelayResource::new(url, config.as_ref().and_then(|i| i.state.clone()));

    let mut to_refresh = relay.generated_signal.subscribe();
    let reconn_conn = Arc::downgrade(&relay);
    tokio::spawn(async move {
        loop {
            match to_refresh.recv().await {
                Ok(()) => {
                    let Some(conn) = reconn_conn.upgrade() else {
                        break;
                    };
                    // update keys
                    let state = RelayConfig::from_relay(&conn, keep_awake_enabled).await;
                    match serde_json::to_string(&state) {
                        Ok(json) => {
                            if let Err(e) = fs::write(config_path, json).await {
                                log!("failed to save {config_path}: {e}");
                            }
                        }
                        Err(e) => log!("failed to encode config: {e}"),
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    // Everything runs in spawned tasks; wait forever without spinning a CPU core
    // (this used to be `loop { }`). `relay` must stay alive, or its manager shuts down.
    std::future::pending::<()>().await;
    drop(relay);
}
