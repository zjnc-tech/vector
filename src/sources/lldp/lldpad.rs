//! Collector for the `lldpad` daemon.
//!
//! `lldpad` ships a small client library (`liblldp_clif`) which is loaded at
//! runtime, just like `liblldpctl` is loaded for `lldpd`. Commands use the
//! textual CLIF protocol spoken by `lldptool`.

use std::ffi::CString;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::os::raw::{c_char, c_int, c_void};
use std::sync::{Mutex, OnceLock};

use super::ffi::{LldpError, LldpInterface, LldpNeighbor};

const CLIF_RSP_OFF: usize = 3;
const MAX_CLIF_MSGBUF: usize = 4096;

const CLIF_MSG_VERSION: u8 = 3;
const LLDP_MOD_MAND: u32 = 1;
const LLDP_CMD_GETTLV: u8 = 1;
const LLDP_OP_LOCAL: u32 = 0x0001;
const LLDP_OP_NEIGHBOR: u32 = 0x0002;
const NEAREST_BRIDGE: u8 = 0;
const INVALID_TLVID: u32 = 127;

const END_OF_LLDPDU_TLV: u8 = 0;
const CHASSIS_ID_TLV: u8 = 1;
const PORT_ID_TLV: u8 = 2;
const SYSTEM_NAME_TLV: u8 = 5;

type ClifOpenFn = unsafe extern "C" fn() -> *mut c_void;
type ClifCloseFn = unsafe extern "C" fn(*mut c_void);
type ClifRequestFn = unsafe extern "C" fn(
    *mut c_void,
    *const c_char,
    usize,
    *mut c_char,
    *mut usize,
    Option<unsafe extern "C" fn(*mut c_char, usize)>,
) -> c_int;

#[derive(Clone, Copy)]
struct LldpadFunctions {
    open: ClifOpenFn,
    close: ClifCloseFn,
    request: ClifRequestFn,
}

static LLDPAD_FUNCTIONS: OnceLock<Result<LldpadFunctions, String>> = OnceLock::new();

// `clif_open()` binds a local abstract socket derived from the PID, so only one
// connection can exist per process at a time. Serialize access to avoid
// EADDRINUSE when multiple LLDP sources scrape concurrently.
static LLDPAD_CONNECTION_LOCK: Mutex<()> = Mutex::new(());

fn load_lldpad_library() -> Result<LldpadFunctions, String> {
    const CANDIDATES: &[&str] = &[
        "liblldp_clif.so.1",
        "liblldp_clif.so",
        "/usr/lib/x86_64-linux-gnu/liblldp_clif.so.1",
        "/usr/lib/liblldp_clif.so.1",
        "/usr/lib64/liblldp_clif.so.1",
        "/lib/liblldp_clif.so.1",
    ];

    unsafe {
        let lib = CANDIDATES
            .iter()
            .find_map(|name| libloading::Library::new(name).ok())
            .ok_or_else(|| "liblldp_clif library not found".to_string())?;

        let open: ClifOpenFn = *lib
            .get(b"clif_open")
            .map_err(|e| format!("failed to load clif_open: {e}"))?;
        let close: ClifCloseFn = *lib
            .get(b"clif_close")
            .map_err(|e| format!("failed to load clif_close: {e}"))?;
        let request: ClifRequestFn = *lib
            .get(b"clif_request")
            .map_err(|e| format!("failed to load clif_request: {e}"))?;

        // Keep the library loaded for the lifetime of the process.
        std::mem::forget(lib);

        Ok(LldpadFunctions {
            open,
            close,
            request,
        })
    }
}

fn functions() -> Result<&'static LldpadFunctions, LldpError> {
    LLDPAD_FUNCTIONS
        .get_or_init(load_lldpad_library)
        .as_ref()
        .map_err(|msg| LldpError::LibraryNotAvailable(msg.clone()))
}

struct LldpadHandle {
    conn: *mut c_void,
    functions: &'static LldpadFunctions,
}

impl LldpadHandle {
    fn new() -> Result<Self, LldpError> {
        let functions = functions()?;
        let conn = unsafe { (functions.open)() };

        if conn.is_null() {
            Err(LldpError::ConnectionFailed)
        } else {
            Ok(Self { conn, functions })
        }
    }

    /// Query the local or neighbor TLVs for one interface.
    ///
    /// `None` means lldpad answered successfully but has no data (for example
    /// because the interface is not managed or no frame was exchanged yet).
    fn get_tlvs(&self, ifname: &str, ops: u32) -> Result<Option<Vec<u8>>, LldpError> {
        let command = build_get_tlv_command(ifname, ops).map_err(LldpError::CommandFailed)?;
        let command = CString::new(command).map_err(|e| LldpError::CommandFailed(e.to_string()))?;

        let mut reply = vec![0u8; MAX_CLIF_MSGBUF];
        let mut reply_len = reply.len();

        let result = unsafe {
            (self.functions.request)(
                self.conn,
                command.as_ptr(),
                command.as_bytes().len(),
                reply.as_mut_ptr() as *mut c_char,
                &mut reply_len,
                None,
            )
        };

        if result < 0 {
            let reason = match result {
                -2 => "request timed out",
                _ => "request failed",
            };
            return Err(LldpError::CommandFailed(format!(
                "lldpad {reason} on {ifname} (code {result})"
            )));
        }

        parse_get_tlv_response(&reply, reply_len).map_err(|e| {
            LldpError::CommandFailed(format!("invalid lldpad response on {ifname}: {e}"))
        })
    }

    fn get_interfaces(&self) -> Result<Vec<LldpInterface>, LldpError> {
        let mut result = Vec::new();

        for ifname in list_interfaces() {
            let tlvs = match self.get_tlvs(&ifname, LLDP_OP_LOCAL)? {
                Some(tlvs) => tlvs,
                None => continue,
            };
            let parsed = parse_tlvs(&tlvs);

            if parsed.system_name.is_none()
                && parsed.chassis_id.is_none()
                && parsed.port_id.is_none()
            {
                continue;
            }

            result.push(LldpInterface {
                name: ifname,
                device_name: device_name(parsed),
            });
        }

        Ok(result)
    }

    fn get_neighbors(&self) -> Result<Vec<LldpNeighbor>, LldpError> {
        let mut result = Vec::new();

        for ifname in list_interfaces() {
            let neighbor_tlvs = match self.get_tlvs(&ifname, LLDP_OP_NEIGHBOR)? {
                Some(tlvs) => tlvs,
                None => continue,
            };
            let mut neighbor = parse_tlvs(&neighbor_tlvs);

            if neighbor.system_name.is_none()
                && neighbor.chassis_id.is_none()
                && neighbor.port_id.is_none()
            {
                continue;
            }

            let remote_port = neighbor.port_id.take().unwrap_or_default();

            let local = match self.get_tlvs(&ifname, LLDP_OP_LOCAL)? {
                Some(tlvs) => parse_tlvs(&tlvs),
                None => ParsedTlvs::default(),
            };

            result.push(LldpNeighbor {
                local_interface: ifname,
                local_device: device_name(local),
                remote_device: device_name(neighbor),
                remote_port,
            });
        }

        Ok(result)
    }
}

impl Drop for LldpadHandle {
    fn drop(&mut self) {
        unsafe {
            (self.functions.close)(self.conn);
        }
    }
}

/// lldpad only keeps one neighbor per port and exposes the interfaces managed
/// by the daemon. Enumerating sysfs is enough; interfaces unknown to lldpad
/// simply answer with a non-zero status and are skipped.
fn list_interfaces() -> Vec<String> {
    let mut interfaces: Vec<String> = std::fs::read_dir("/sys/class/net")
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .filter(|entry| entry.path().is_dir())
                .filter_map(|entry| entry.file_name().into_string().ok())
                .filter(|name| name != "lo")
                .collect()
        })
        .unwrap_or_default();

    interfaces.sort();
    interfaces
}

fn build_get_tlv_command(ifname: &str, ops: u32) -> Result<String, String> {
    let len = ifname.len();
    if len > u8::MAX as usize {
        return Err(format!("interface name too long: {ifname}"));
    }

    // Mirror `render_cmd()` from lldptool:
    // MOD_CMD | module id | CMD_REQUEST | version | command | ops |
    // ifname length | ifname | agent type | tlvid
    Ok(format!(
        "M{LLDP_MOD_MAND:08x}C{CLIF_MSG_VERSION:1x}{LLDP_CMD_GETTLV:02x}{ops:08x}{len:02x}{ifname}{NEAREST_BRIDGE:02x}{INVALID_TLVID:08x}"
    ))
}

fn parse_get_tlv_response(reply: &[u8], reply_len: usize) -> Result<Option<Vec<u8>>, String> {
    if reply_len > reply.len() || reply_len < CLIF_RSP_OFF + 1 {
        return Err("truncated response".to_string());
    }
    let reply = &reply[..reply_len];

    if reply[0] != b'R' {
        return Err("missing response marker".to_string());
    }

    let status = parse_hex_u8(&reply[1..3]).ok_or_else(|| "invalid status".to_string())?;
    if status != 0 {
        debug!("lldpad returned command status {status}");
        return Ok(None);
    }

    if reply[CLIF_RSP_OFF] != b'C' {
        return Err("missing command response marker".to_string());
    }

    // R<status>C<version><cmd><ops><ifname len><ifname><tlvid>
    let ifname_len_offset = CLIF_RSP_OFF + 1 + 1 + 2 + 8;
    if reply.len() < ifname_len_offset + 2 {
        return Err("truncated command header".to_string());
    }

    let ifname_len = parse_hex_u8(&reply[ifname_len_offset..ifname_len_offset + 2])
        .ok_or_else(|| "invalid interface name length".to_string())? as usize;
    let payload_offset = ifname_len_offset + 2 + ifname_len + 8;

    if reply.len() < payload_offset {
        return Err("truncated command payload".to_string());
    }

    decode_hex(&reply[payload_offset..]).map(Some)
}

fn decode_hex(input: &[u8]) -> Result<Vec<u8>, String> {
    if input.len() % 2 != 0 {
        return Err("odd-length hex payload".to_string());
    }

    input
        .chunks_exact(2)
        .map(|pair| parse_hex_u8(pair).ok_or_else(|| "invalid hex payload".to_string()))
        .collect()
}

fn parse_hex_u8(bytes: &[u8]) -> Option<u8> {
    let text = std::str::from_utf8(bytes).ok()?;
    u8::from_str_radix(text, 16).ok()
}

#[derive(Debug, Default, PartialEq, Eq)]
struct ParsedTlvs {
    chassis_id: Option<String>,
    port_id: Option<String>,
    system_name: Option<String>,
}

fn device_name(parsed: ParsedTlvs) -> String {
    parsed
        .system_name
        .filter(|name| !name.is_empty())
        .or(parsed.chassis_id)
        .unwrap_or_default()
}

fn parse_tlvs(bytes: &[u8]) -> ParsedTlvs {
    let mut parsed = ParsedTlvs::default();
    let mut offset = 0;

    while offset + 2 <= bytes.len() {
        let header = u16::from_be_bytes([bytes[offset], bytes[offset + 1]]);
        let tlv_type = (header >> 9) as u8;
        let length = (header & 0x01ff) as usize;
        offset += 2;

        if tlv_type == END_OF_LLDPDU_TLV || offset + length > bytes.len() {
            break;
        }

        let value = &bytes[offset..offset + length];
        offset += length;

        match tlv_type {
            CHASSIS_ID_TLV => {
                if let Some(id) = decode_chassis_id(value) {
                    parsed.chassis_id = Some(id);
                }
            }
            PORT_ID_TLV => {
                if let Some(id) = decode_port_id(value) {
                    parsed.port_id = Some(id);
                }
            }
            SYSTEM_NAME_TLV => {
                parsed.system_name = Some(decode_string(value));
            }
            _ => {}
        }
    }

    parsed
}

fn decode_chassis_id(value: &[u8]) -> Option<String> {
    let (subtype, data) = value.split_first()?;

    Some(match subtype {
        4 => decode_mac(data),
        5 => decode_network_address(data),
        _ => decode_string(data),
    })
}

fn decode_port_id(value: &[u8]) -> Option<String> {
    let (subtype, data) = value.split_first()?;

    Some(match subtype {
        3 => decode_mac(data),
        4 => decode_network_address(data),
        _ => decode_string(data),
    })
}

fn decode_mac(data: &[u8]) -> String {
    if data.len() < 6 {
        return decode_string(data);
    }

    data[..6]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<Vec<_>>()
        .join(":")
}

fn decode_network_address(data: &[u8]) -> String {
    let Some((family, address)) = data.split_first() else {
        return String::new();
    };

    match family {
        1 if address.len() >= 4 => {
            Ipv4Addr::new(address[0], address[1], address[2], address[3]).to_string()
        }
        2 if address.len() >= 16 => {
            let octets: [u8; 16] = address[..16].try_into().expect("checked length");
            Ipv6Addr::from(octets).to_string()
        }
        _ => decode_string(data),
    }
}

fn decode_string(data: &[u8]) -> String {
    String::from_utf8_lossy(data)
        .trim_end_matches('\0')
        .to_string()
}

pub async fn get_lldp_interfaces_async() -> Result<Vec<LldpInterface>, LldpError> {
    tokio::task::spawn_blocking(|| {
        let _guard = LLDPAD_CONNECTION_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let handle = LldpadHandle::new()?;
        handle.get_interfaces()
    })
    .await
    .map_err(|_| LldpError::ThreadJoinFailed)?
}

pub async fn get_lldp_neighbors_async() -> Result<Vec<LldpNeighbor>, LldpError> {
    tokio::task::spawn_blocking(|| {
        let _guard = LLDPAD_CONNECTION_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let handle = LldpadHandle::new()?;
        handle.get_neighbors()
    })
    .await
    .map_err(|_| LldpError::ThreadJoinFailed)?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_get_tlv_command() {
        let command = build_get_tlv_command("eth0", LLDP_OP_NEIGHBOR).unwrap();

        assert_eq!(
            command,
            ["M", "00000001", "C3", "01", "00000002", "04", "eth0", "00", "0000007f"].concat()
        );
    }

    #[test]
    fn parses_get_tlv_response() {
        let payload = [
            "020704001122334455", // chassis id: MAC
            "04050565746830",     // port id: interface name eth0
            "0a046c656166",       // system name: leaf
            "0000",               // end of LLDPDU
        ]
        .concat();
        let response = [
            "R00".to_string(),
            "C3".to_string(),
            "01".to_string(),
            "00000002".to_string(),
            "04".to_string(),
            "eth0".to_string(),
            "0000007f".to_string(),
            payload,
        ]
        .concat();

        let tlvs = parse_get_tlv_response(response.as_bytes(), response.len())
            .unwrap()
            .unwrap();
        let parsed = parse_tlvs(&tlvs);

        assert_eq!(parsed.chassis_id.as_deref(), Some("00:11:22:33:44:55"));
        assert_eq!(parsed.port_id.as_deref(), Some("eth0"));
        assert_eq!(parsed.system_name.as_deref(), Some("leaf"));
    }

    #[test]
    fn response_with_error_status_has_no_data() {
        let response = b"R02C3010000000204eth000000007f";

        assert_eq!(
            parse_get_tlv_response(response, response.len()).unwrap(),
            None
        );
    }

    #[test]
    fn decodes_network_addresses() {
        let ipv4 = [1, 192, 168, 1, 2];
        let ipv6 = [
            2, 0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,
        ];

        assert_eq!(decode_network_address(&ipv4), "192.168.1.2");
        assert_eq!(decode_network_address(&ipv6), "2001:db8::1");
    }
}
