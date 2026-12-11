/// Classify a device by its LLDP system name.
pub(crate) fn device_role(name: &str) -> &'static str {
    let name = name.to_ascii_uppercase();

    if name.contains("RASW") || name.contains("EHSW ") || name.contains("LEAF") {
        "leaf"
    } else if name.contains("RDSW") || name.contains("EDSW ") || name.contains("SPINE") {
        "spine"
    } else {
        "node"
    }
}

#[cfg(test)]
mod tests {
    use super::device_role;

    #[test]
    fn classifies_device_roles() {
        assert_eq!(device_role("RASW-01"), "leaf");
        assert_eq!(device_role("ehsw 01"), "leaf");
        assert_eq!(device_role("leaf-switch-01"), "leaf");
        assert_eq!(device_role("RDSW-01"), "spine");
        assert_eq!(device_role("EDSW 01"), "spine");
        assert_eq!(device_role("spine-01"), "spine");
        assert_eq!(device_role("node06"), "node");
        assert_eq!(device_role("gpu-node-01"), "node");
    }
}
