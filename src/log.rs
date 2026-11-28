use std::time::{SystemTime, UNIX_EPOCH};

/// Where the LaunchDaemon sends stdout/stderr (see the package's plist).
pub const LOG_PATH: &str = "/var/log/relayserver.log";
/// The log is cut back to empty at startup once it grows past this.
const LOG_MAX_BYTES: u64 = 1024 * 1024;

/// `YYYY-MM-DDTHH:MM:SSZ` for now (UTC), without pulling in a date crate.
pub fn timestamp() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let (days, rem) = ((secs / 86400) as i64, secs % 86400);
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + if month <= 2 { 1 } else { 0 };
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// Empties the log if it has grown too big (launchd appends to it, so this is safe).
pub fn trim_log() {
    if let Ok(meta) = std::fs::metadata(LOG_PATH) {
        if meta.len() > LOG_MAX_BYTES {
            if let Ok(file) = std::fs::OpenOptions::new().write(true).open(LOG_PATH) {
                let _ = file.set_len(0);
            }
        }
    }
}

macro_rules! log {
    ($($arg:tt)*) => {
        println!("{} {}", $crate::log::timestamp(), format_args!($($arg)*))
    };
}
