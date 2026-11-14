//! Small formatting and parsing helpers for the TUI.

use ration_proto::UnixMillis;

/// Human-readable byte count: `512B`, `3.2M`, `16G`.
pub fn bytes(n: u64) -> String {
    if n < 1024 {
        return format!("{n}B");
    }
    let units = ["K", "M", "G", "T", "P"];
    let mut v = n as f64 / 1024.0;
    let mut i = 0;
    while v >= 1024.0 && i + 1 < units.len() {
        v /= 1024.0;
        i += 1;
    }
    let s = if v >= 100.0 { format!("{v:.0}") } else { format!("{v:.1}") };
    let s = s.strip_suffix(".0").unwrap_or(&s).to_string();
    format!("{s}{}", units[i])
}

/// Bytes or `inf` for an unlimited value.
pub fn limit(v: Option<u64>) -> String {
    v.map(bytes).unwrap_or_else(|| "inf".to_string())
}

/// Duration in ms as `850ms`, `3s`, `4m12s`, `2h05m`.
pub fn duration_ms(ms: u64) -> String {
    let s = ms / 1000;
    if ms < 1000 {
        format!("{ms}ms")
    } else if s < 60 {
        format!("{s}s")
    } else if s < 3600 {
        format!("{}m{:02}s", s / 60, s % 60)
    } else {
        format!("{}h{:02}m", s / 3600, (s % 3600) / 60)
    }
}

/// Duration between two optional timestamps.
#[allow(dead_code)] // used by tests / kept as API
pub fn span(from: Option<UnixMillis>, to: Option<UnixMillis>) -> String {
    match (from, to) {
        (Some(a), Some(b)) => duration_ms(b.saturating_sub(a)),
        _ => "-".to_string(),
    }
}

/// Truncate to `max` chars, ending with `…` when cut. Control characters
/// (newlines, tabs) become spaces.
pub fn truncate(s: &str, max: usize) -> String {
    let flat: String = s.chars().map(|c| if c.is_control() { ' ' } else { c }).collect();
    if flat.chars().count() <= max {
        return flat;
    }
    if max == 0 {
        return String::new();
    }
    let mut out: String = flat.chars().take(max - 1).collect();
    out.push('…');
    out
}

fn is_infinity(s: &str) -> bool {
    matches!(s, "" | "infinity" | "inf" | "max")
}

/// Parse a memory size: `16G`, `512M`, `1.5g`, `1073741824`, `infinity`.
/// `Ok(None)` means unlimited.
pub fn parse_bytes(s: &str) -> Result<Option<u64>, String> {
    let t = s.trim().to_ascii_lowercase();
    if is_infinity(&t) {
        return Ok(None);
    }
    let t = t.strip_suffix("ib").or_else(|| t.strip_suffix('b')).unwrap_or(&t);
    let (num, mult) = match t.chars().last() {
        Some('k') => (&t[..t.len() - 1], 1u64 << 10),
        Some('m') => (&t[..t.len() - 1], 1u64 << 20),
        Some('g') => (&t[..t.len() - 1], 1u64 << 30),
        Some('t') => (&t[..t.len() - 1], 1u64 << 40),
        _ => (t, 1),
    };
    let v: f64 = num.trim().parse().map_err(|_| format!("bad size {s:?}"))?;
    if !v.is_finite() || v < 0.0 {
        return Err(format!("bad size {s:?}"));
    }
    Ok(Some((v * mult as f64) as u64))
}

/// Parse a CPU quota (`1600%`, `1600`, `infinity`) into microseconds of CPU
/// per second. `Ok(None)` means unlimited.
pub fn parse_cpu_quota(s: &str) -> Result<Option<u64>, String> {
    let t = s.trim().to_ascii_lowercase();
    if is_infinity(&t) {
        return Ok(None);
    }
    let num = t.strip_suffix('%').unwrap_or(&t);
    let v: f64 = num.trim().parse().map_err(|_| format!("bad CPU quota {s:?}"))?;
    if !v.is_finite() || v <= 0.0 {
        return Err(format!("bad CPU quota {s:?}"));
    }
    Ok(Some((v * 10_000.0) as u64))
}

/// Parse a task limit: a number or `infinity`.
pub fn parse_tasks(s: &str) -> Result<Option<u64>, String> {
    let t = s.trim().to_ascii_lowercase();
    if is_infinity(&t) {
        return Ok(None);
    }
    t.parse().map(Some).map_err(|_| format!("bad task limit {s:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_formatting() {
        assert_eq!(bytes(512), "512B");
        assert_eq!(bytes(16 << 30), "16G");
        assert_eq!(bytes(3 << 29), "1.5G");
        assert_eq!(bytes(300 << 20), "300M");
    }

    #[test]
    fn durations() {
        assert_eq!(duration_ms(850), "850ms");
        assert_eq!(duration_ms(3_000), "3s");
        assert_eq!(duration_ms(252_000), "4m12s");
        assert_eq!(duration_ms(7_500_000), "2h05m");
    }

    #[test]
    fn truncation() {
        assert_eq!(truncate("hello", 10), "hello");
        assert_eq!(truncate("hello world", 6), "hello…");
        assert_eq!(truncate("a\nb", 10), "a b");
    }

    #[test]
    fn parsing() {
        assert_eq!(parse_bytes("16G"), Ok(Some(16 << 30)));
        assert_eq!(parse_bytes("1.5g"), Ok(Some(3 << 29)));
        assert_eq!(parse_bytes("512MiB"), Ok(Some(512 << 20)));
        assert_eq!(parse_bytes("infinity"), Ok(None));
        assert_eq!(parse_bytes(""), Ok(None));
        assert!(parse_bytes("abc").is_err());
        assert_eq!(parse_cpu_quota("1600%"), Ok(Some(16_000_000)));
        assert_eq!(parse_cpu_quota("200"), Ok(Some(2_000_000)));
        assert!(parse_cpu_quota("0").is_err());
        assert_eq!(parse_tasks("4096"), Ok(Some(4096)));
        assert_eq!(parse_tasks("max"), Ok(None));
        assert!(parse_tasks("x").is_err());
    }
}
