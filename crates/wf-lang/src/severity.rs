//! 告警级别词表（产品默认）。
//!
//! 引擎本身只承载「全局级别（ordinal）+ 名字」；具体词表是**产品约定**，集中在
//! 这里，便于替换（后续可上移到 `wf-config` / profile）。
//!
//! 当前默认：`info < warning < critical`（0/1/2）。规则可以只声明子集
//! （例如只用 `warning` / `critical`），级别仍按全局序数落值，因此跨规则可比。

/// 默认告警级别词表，从低到高。
pub const SEVERITY_SCALE: &[&str] = &["info", "warning", "critical"];

/// 名字 → 全局级别（0..N）。未知名字返回 `None`。
pub fn severity_level(name: &str) -> Option<u8> {
    SEVERITY_SCALE
        .iter()
        .position(|known| *known == name)
        .map(|index| index as u8)
}

/// 全局级别 → 名字（用于 explain / 诊断）。
pub fn severity_name(level: u8) -> Option<&'static str> {
    SEVERITY_SCALE.get(level as usize).copied()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scale_is_ordered_info_warning_critical() {
        assert_eq!(severity_level("info"), Some(0));
        assert_eq!(severity_level("warning"), Some(1));
        assert_eq!(severity_level("critical"), Some(2));
        assert_eq!(severity_level("unknown"), None);
        assert_eq!(severity_name(1), Some("warning"));
    }
}
