//hardware.rs
use std::alloc::{alloc_zeroed, dealloc, Layout};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use log::{info, warn, error};
use std::time::{SystemTime, UNIX_EPOCH};
use std::sync::Arc;
use uuid::Uuid;
use rusqlite::{params, Connection};
use serde_json::json;
use std::os::unix::io::{AsRawFd, IntoRawFd};

use crate::format::*;
use crate::config::{ALIGNMENT, HuskConfig, SidecarBridge};

// ---------------------------------------------------------
// Tank Gauge: Capacity and Status Check
// ---------------------------------------------------------
pub fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    const TB: f64 = GB * 1024.0;
    let b = bytes as f64;
    if b >= TB { format!("{:.2} TB", b / TB) }
    else if b >= GB { format!("{:.2} GB", b / GB) }
    else if b >= MB { format!("{:.2} MB", b / MB) }
    else if b >= KB { format!("{:.2} KB", b / KB) }
    else { format!("{} B", bytes) }
}
// ---------------------------------------------------------
// SCSI SG_IO Transport & Non-Intrusive /dev/sgY Resolution
// ---------------------------------------------------------
pub const SG_IO: libc::c_ulong = 0x2285;
pub const SG_DXFER_NONE: libc::c_int = -1;
pub const SG_DXFER_FROM_DEV: libc::c_int = -3;

#[repr(C)]
pub struct SgIoHdr {
    pub interface_id: libc::c_int,
    pub dxfer_direction: libc::c_int,
    pub cmd_len: libc::c_uchar,
    pub mx_sb_len: libc::c_uchar,
    pub iovec_count: libc::c_ushort,
    pub dxfer_len: libc::c_uint,
    pub dxferp: *mut libc::c_void,
    pub cmdp: *mut libc::c_uchar,
    pub sbp: *mut libc::c_uchar,
    pub timeout: libc::c_uint,
    pub flags: libc::c_uint,
    pub pack_id: libc::c_int,
    pub usr_ptr: *mut libc::c_void,
    pub status: libc::c_uchar,
    pub masked_status: libc::c_uchar,
    pub msg_status: libc::c_uchar,
    pub sb_len_wr: libc::c_uchar,
    pub host_status: libc::c_ushort,
    pub driver_status: libc::c_ushort,
    pub resid: libc::c_int,
    pub duration: libc::c_uint,
    pub info: libc::c_uint,
}

pub fn parse_scsi_sense(sense: &[u8]) -> Option<(u8, u8, u8)> {
    if sense.is_empty() { return None; }
    match sense[0] & 0x7F {
        0x70 | 0x71 if sense.len() >= 14 => Some((sense[2] & 0x0F, sense[12], sense[13])),
        0x72 | 0x73 if sense.len() >= 4 => Some((sense[1] & 0x0F, sense[2], sense[3])),
        _ => None,
    }
}

pub fn sg_io_cmd(
    fd: i32,
    cdb: &[u8],
    dxfer_direction: libc::c_int,
    data: &mut [u8],
    timeout_ms: u32,
) -> std::io::Result<usize> {
    let mut cdb_buf = cdb.to_vec();
    for attempt in 0..2 {
        let mut sense = [0u8; 64];
        let mut hdr = SgIoHdr {
            interface_id: b'S' as libc::c_int,
            dxfer_direction,
            cmd_len: cdb_buf.len() as libc::c_uchar,
            mx_sb_len: sense.len() as libc::c_uchar,
            iovec_count: 0,
            dxfer_len: data.len() as libc::c_uint,
            dxferp: if data.is_empty() { std::ptr::null_mut() } else { data.as_mut_ptr() as *mut libc::c_void },
            cmdp: cdb_buf.as_mut_ptr(),
            sbp: sense.as_mut_ptr(),
            timeout: timeout_ms,
            flags: 0,
            pack_id: 0,
            usr_ptr: std::ptr::null_mut(),
            status: 0,
            masked_status: 0,
            msg_status: 0,
            sb_len_wr: 0,
            host_status: 0,
            driver_status: 0,
            resid: 0,
            duration: 0,
            info: 0,
        };

        let ret = unsafe { libc::ioctl(fd, SG_IO, &mut hdr) };
        if ret < 0 {
            return Err(std::io::Error::last_os_error());
        }

        let sb_len = (hdr.sb_len_wr as usize).min(sense.len());
        let parsed_sense = parse_scsi_sense(&sense[..sb_len]);

        if hdr.status == 0x02 {
            if let Some((sk, asc, ascq)) = parsed_sense {
                if sk == 0x06 && attempt == 0 {
                    continue; // Retry once on UNIT ATTENTION
                }
                if sk >= 0x02 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        format!("SCSI CHECK CONDITION: SK=0x{:02X} ASC=0x{:02X} ASCQ=0x{:02X}", sk, asc, ascq),
                    ));
                }
            } else {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    "SCSI CHECK CONDITION (no sense)",
                ));
            }
        } else if hdr.status != 0 || hdr.host_status != 0 || (hdr.driver_status & 0x07) != 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!(
                    "SCSI error: status=0x{:02X} host=0x{:04X} driver=0x{:04X}",
                    hdr.status, hdr.host_status, hdr.driver_status
                ),
            ));
        }

        let transferred = (data.len() as isize - hdr.resid as isize).clamp(0, data.len() as isize) as usize;
        return Ok(transferred);
    }
    unreachable!()
}

pub fn resolve_sg_device(tape_dev: &str) -> Option<String> {
    let resolved = std::fs::canonicalize(tape_dev).unwrap_or_else(|_| std::path::PathBuf::from(tape_dev));
    let dev_name = resolved.file_name()?.to_str()?;
    if dev_name.starts_with("sg") {
        return Some(resolved.to_string_lossy().into_owned());
    }
    let sg_dir = format!("/sys/class/scsi_tape/{}/device/scsi_generic", dev_name);
    let mut entries = std::fs::read_dir(&sg_dir).ok()?;
    while let Some(Ok(entry)) = entries.next() {
        let sg_name = entry.file_name().to_string_lossy().into_owned();
        if sg_name.starts_with("sg") {
            let sg_path = format!("/dev/{}", sg_name);
            if Path::new(&sg_path).exists() {
                return Some(sg_path);
            }
        }
    }
    None
}

fn open_sg_readonly(tape_dev: &str) -> Option<File> {
    let sg_path = resolve_sg_device(tape_dev)?;
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(sg_path)
        .ok()
}

// ---------------------------------------------------------
// SCSI Parsers: Density (MODE SENSE 6/10), MAM (READ ATTRIBUTE 0x8C), Log Pages
// ---------------------------------------------------------
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModeSenseInfo {
    pub density_code: u8,
    pub write_protected: bool,
    pub block_length: u32,
}

pub fn parse_mode_sense_6(data: &[u8]) -> Option<ModeSenseInfo> {
    if data.len() < 4 { return None; }
    let write_protected = (data[2] & 0x80) != 0;
    let bd_len = data[3] as usize;
    if bd_len < 8 || data.len() < 4 + 8 { return None; }
    let bd = &data[4..12];
    let density_code = bd[0];
    let block_length = u32::from_be_bytes([0, bd[5], bd[6], bd[7]]);
    Some(ModeSenseInfo { density_code, write_protected, block_length })
}

pub fn parse_mode_sense_10(data: &[u8]) -> Option<ModeSenseInfo> {
    if data.len() < 8 { return None; }
    let write_protected = (data[3] & 0x80) != 0;
    let bd_len = u16::from_be_bytes([data[6], data[7]]) as usize;
    if bd_len < 8 || data.len() < 8 + 8 { return None; }
    let bd = &data[8..16];
    let density_code = bd[0];
    let block_length = u32::from_be_bytes([0, bd[5], bd[6], bd[7]]);
    Some(ModeSenseInfo { density_code, write_protected, block_length })
}

pub fn lto_density_info(density_code: u8) -> Option<(&'static str, u64)> {
    match density_code {
        0x40 => Some(("LTO-1", 100_000_000_000)),
        0x42 => Some(("LTO-2", 200_000_000_000)),
        0x44 => Some(("LTO-3", 400_000_000_000)),
        0x46 => Some(("LTO-4", 800_000_000_000)),
        0x58 => Some(("LTO-5", 1_500_000_000_000)),
        0x5A => Some(("LTO-6", 2_500_000_000_000)),
        0x5C => Some(("LTO-7", 6_000_000_000_000)),
        0x5D => Some(("LTO-7M", 9_000_000_000_000)),
        0x5E => Some(("LTO-8", 12_000_000_000_000)),
        0x60 => Some(("LTO-9", 18_000_000_000_000)),
        _ => None,
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MamAttributes {
    pub remaining_capacity_mib: Option<u64>,
    pub max_capacity_mib: Option<u64>,
    pub medium_manufacturer: Option<String>,
    pub medium_serial: Option<String>,
    pub medium_density_code: Option<u8>,
    pub medium_type: Option<u8>,
    pub barcode_label: Option<String>,
}

fn decode_be_u64(bytes: &[u8]) -> u64 {
    let mut val = 0u64;
    for &b in &bytes[bytes.len().saturating_sub(8)..] {
        val = (val << 8) | (b as u64);
    }
    val
}

pub fn parse_read_attribute(data: &[u8]) -> Option<MamAttributes> {
    if data.len() < 4 { return None; }
    let avail = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) as usize;
    let end = (4 + avail).min(data.len());
    let mut attrs = MamAttributes::default();
    let mut off = 4usize;

    while off + 5 <= end {
        let id = u16::from_be_bytes([data[off], data[off + 1]]);
        let len = u16::from_be_bytes([data[off + 3], data[off + 4]]) as usize;
        let val_start = off + 5;
        let val_end = val_start.saturating_add(len);
        if val_end > end { break; }
        let val = &data[val_start..val_end];

        match id {
            0x0000 if !val.is_empty() => attrs.remaining_capacity_mib = Some(decode_be_u64(val)),
            0x0001 if !val.is_empty() => attrs.max_capacity_mib = Some(decode_be_u64(val)),
            0x0400 => {
                let s = String::from_utf8_lossy(val).trim_matches(|c: char| c == '\0' || c.is_whitespace()).to_string();
                if !s.is_empty() { attrs.medium_manufacturer = Some(s); }
            }
            0x0401 => {
                let s = String::from_utf8_lossy(val).trim_matches(|c: char| c == '\0' || c.is_whitespace()).to_string();
                if !s.is_empty() { attrs.medium_serial = Some(s); }
            }
            0x0405 if !val.is_empty() => attrs.medium_density_code = Some(val[0]),
            0x0408 if !val.is_empty() => attrs.medium_type = Some(val[0]),
            0x0803 => {
                let s = String::from_utf8_lossy(val).trim_matches(|c: char| c == '\0' || c.is_whitespace()).to_string();
                if !s.is_empty() { attrs.barcode_label = Some(s); }
            }
            _ => {}
        }
        off = val_end;
    }
    Some(attrs)
}

pub fn parse_log_sense_page(data: &[u8]) -> Option<(u8, Vec<(u16, Vec<u8>)>)> {
    if data.len() < 4 { return None; }
    let page_code = data[0] & 0x3F;
    let page_len = u16::from_be_bytes([data[2], data[3]]) as usize;
    let end = (4 + page_len).min(data.len());
    let mut params = Vec::new();
    let mut off = 4usize;

    while off + 4 <= end {
        let code = u16::from_be_bytes([data[off], data[off + 1]]);
        let plen = data[off + 3] as usize;
        let vstart = off + 4;
        let vend = vstart.saturating_add(plen);
        if vend > end { break; }
        params.push((code, data[vstart..vend].to_vec()));
        off = vend;
    }
    Some((page_code, params))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TapeAlertFlag {
    pub code: u16,
    pub label: &'static str,
    pub critical: bool,
}

fn tape_alert_meta(code: u16) -> (&'static str, bool) {
    match code {
        1 => ("Read warning", false),
        2 => ("Write warning", false),
        3 => ("Hard error", true),
        4 => ("Media failure", true),
        5 => ("Read failure", true),
        6 => ("Write failure", true),
        7 => ("Media life expired", true),
        8 => ("Not data grade media", false),
        9 => ("Write protect", false),
        15 => ("Cartridge memory failure", true),
        16 => ("Forced eject", false),
        20 => ("Clean now", true),
        21 => ("Clean periodic", false),
        22 => ("Expired cleaning media", true),
        23 => ("Invalid cleaning tape", true),
        30 => ("Hardware A fault", true),
        31 => ("Hardware B fault", true),
        32 => ("Interface error", false),
        35 => ("Drive humidity", false),
        36 => ("Drive temperature", false),
        37 => ("Drive voltage", false),
        38 => ("Predictive failure", true),
        39 => ("Diagnostics required", false),
        52 => ("Tape system area write failure", true),
        53 => ("Tape system area read failure", true),
        55 => ("Loading failure", true),
        56 => ("Unrecoverable unload failure", true),
        _ => ("TapeAlert active", false),
    }
}

pub fn parse_tape_alert_page(data: &[u8]) -> Option<Vec<TapeAlertFlag>> {
    let (page, params) = parse_log_sense_page(data)?;
    if page != 0x2E { return None; }
    let mut active = Vec::new();
    for (code, val) in params {
        if val.first().copied().unwrap_or(0) != 0 {
            let (label, critical) = tape_alert_meta(code);
            active.push(TapeAlertFlag { code, label, critical });
        }
    }
    Some(active)
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DeviceStatistics {
    pub lifetime_loads: Option<u64>,
    pub lifetime_cleans: Option<u64>,
    pub power_on_hours: Option<u64>,
    pub head_hours: Option<u64>,
    pub hours_since_clean: Option<u64>,
}

pub fn parse_device_stats_page(data: &[u8]) -> Option<DeviceStatistics> {
    let (page, params) = parse_log_sense_page(data)?;
    if page != 0x14 { return None; }
    let mut stats = DeviceStatistics::default();
    for (code, val) in params {
        if val.is_empty() { continue; }
        let v = decode_be_u64(&val);
        match code {
            0x0000 => stats.lifetime_loads = Some(v),
            0x0001 => stats.lifetime_cleans = Some(v),
            0x0002 => stats.power_on_hours = Some(v),
            0x0003 => stats.head_hours = Some(v),
            0x0009 => stats.hours_since_clean = Some(v),
            _ => {}
        }
    }
    Some(stats)
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct VolumeStatistics {
    pub mount_count: Option<u64>,
    pub write_retries: Option<u64>,
    pub unrecovered_write_errors: Option<u64>,
    pub read_retries: Option<u64>,
    pub unrecovered_read_errors: Option<u64>,
}

pub fn parse_volume_stats_page(data: &[u8]) -> Option<VolumeStatistics> {
    let (page, params) = parse_log_sense_page(data)?;
    if page != 0x17 { return None; }
    let mut stats = VolumeStatistics::default();
    for (code, val) in params {
        if val.is_empty() { continue; }
        let v = decode_be_u64(&val);
        match code {
            0x0002 => stats.mount_count = Some(v),
            0x0004 => stats.write_retries = Some(v),
            0x0005 => stats.unrecovered_write_errors = Some(v),
            0x0009 => stats.read_retries = Some(v),
            0x000A => stats.unrecovered_read_errors = Some(v),
            _ => {}
        }
    }
    Some(stats)
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct TapeCapacityLog {
    pub main_remaining_mib: Option<u64>,
    pub main_max_mib: Option<u64>,
}

pub fn parse_tape_capacity_page(data: &[u8]) -> Option<TapeCapacityLog> {
    let (page, params) = parse_log_sense_page(data)?;
    if page != 0x31 { return None; }
    let mut cap = TapeCapacityLog::default();
    for (code, val) in params {
        if val.is_empty() { continue; }
        let v = decode_be_u64(&val);
        match code {
            0x0001 => cap.main_remaining_mib = Some(v),
            0x0003 => cap.main_max_mib = Some(v),
            _ => {}
        }
    }
    Some(cap)
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct WriteErrorCounters {
    pub corrected_no_delay: u64,
    pub corrected_with_delay: u64,
    pub total_rewrites: u64,
    pub total_corrected: u64,
    pub bytes_processed: u64,
    pub uncorrected_errors: u64,
}

pub fn parse_write_error_counters_page(data: &[u8]) -> Option<WriteErrorCounters> {
    let (page, params) = parse_log_sense_page(data)?;
    if page != 0x02 { return None; }
    let mut counters = WriteErrorCounters::default();
    for (code, val) in params {
        if val.is_empty() { continue; }
        let v = decode_be_u64(&val);
        match code {
            0x0000 => counters.corrected_no_delay = v,
            0x0001 => counters.corrected_with_delay = v,
            0x0002 => counters.total_rewrites = v,
            0x0003 => counters.total_corrected = v,
            0x0005 => counters.bytes_processed = v,
            0x0006 => counters.uncorrected_errors = v,
            _ => {}
        }
    }
    Some(counters)
}

#[derive(Debug, Default, Clone)]
pub struct TapeIdentity {
    pub cartridge_serial: Option<String>,
    pub media_generation: Option<String>,
    pub density_code: Option<u8>,
    pub native_capacity_bytes: Option<u64>,
    pub write_protected: bool,
    pub is_cleaning_media: bool,
}

#[derive(Debug, Default, Clone)]
pub struct TapeTelemetry {
    pub tape_alerts: Vec<TapeAlertFlag>,
    pub device_stats: Option<DeviceStatistics>,
    pub volume_stats: Option<VolumeStatistics>,
    pub cleaning_required: bool,
}

fn scsi_mode_sense_fd(fd: i32) -> Option<ModeSenseInfo> {
    let mut buf = [0u8; 64];
    let cdb6 = [0x1A, 0x00, 0x00, 0x00, buf.len() as u8, 0x00];
    if let Ok(n) = sg_io_cmd(fd, &cdb6, SG_DXFER_FROM_DEV, &mut buf, 10_000) {
        if let Some(info) = parse_mode_sense_6(&buf[..n]) {
            return Some(info);
        }
    }
    buf.fill(0);
    let len_be = (buf.len() as u16).to_be_bytes();
    let cdb10 = [0x5A, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, len_be[0], len_be[1], 0x00];
    if let Ok(n) = sg_io_cmd(fd, &cdb10, SG_DXFER_FROM_DEV, &mut buf, 10_000) {
        return parse_mode_sense_10(&buf[..n]);
    }
    None
}

fn scsi_read_attribute_fd(fd: i32, first_attr: u16) -> Option<MamAttributes> {
    let mut buf = vec![0u8; 4096];
    let attr_be = first_attr.to_be_bytes();
    let len_be = (buf.len() as u32).to_be_bytes();
    let cdb = [
        0x8C, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        attr_be[0], attr_be[1], 0x00,
        len_be[0], len_be[1], len_be[2], len_be[3], 0x00, 0x00,
    ];
    let n = sg_io_cmd(fd, &cdb, SG_DXFER_FROM_DEV, &mut buf, 10_000).ok()?;
    parse_read_attribute(&buf[..n])
}

fn scsi_log_sense_fd(fd: i32, page_code: u8) -> Option<Vec<u8>> {
    let mut buf = vec![0u8; 4096];
    let len_be = (buf.len() as u16).to_be_bytes();
    let cdb = [
        0x4D, 0x00, 0x40 | (page_code & 0x3F), 0x00,
        0x00, 0x00, 0x00, len_be[0], len_be[1], 0x00,
    ];
    let n = sg_io_cmd(fd, &cdb, SG_DXFER_FROM_DEV, &mut buf, 10_000).ok()?;
    buf.truncate(n);
    Some(buf)
}

pub fn probe_tape_identity_fd(fd: i32) -> Option<TapeIdentity> {
    let mut id = TapeIdentity::default();

    let mode = scsi_mode_sense_fd(fd);
    if let Some(ref m) = mode {
        id.density_code = Some(m.density_code);
        id.write_protected = m.write_protected;
    }

    let mam_part = scsi_read_attribute_fd(fd, 0x0000);
    let mam_media = if mam_part.as_ref().and_then(|m| m.medium_serial.as_ref()).is_some() {
        mam_part.clone()
    } else {
        scsi_read_attribute_fd(fd, 0x0400)
    };

    if let Some(ref m) = mam_media {
        id.cartridge_serial = m.medium_serial.clone();
        id.is_cleaning_media = m.medium_type == Some(0x01);
        if id.density_code.is_none() || id.density_code == Some(0) {
            id.density_code = m.medium_density_code;
        }
    }

    if let Some(code) = id.density_code {
        if let Some((gen_name, cap_bytes)) = lto_density_info(code) {
            id.media_generation = Some(gen_name.to_string());
            id.native_capacity_bytes = Some(cap_bytes);
        }
    }

    if let Some(max_mib) = mam_part.and_then(|m| m.max_capacity_mib).filter(|&v| v > 0) {
        id.native_capacity_bytes = Some(max_mib * 1024 * 1024);
    } else if id.native_capacity_bytes.is_none() {
        if let Some(raw) = scsi_log_sense_fd(fd, 0x31) {
            if let Some(cap) = parse_tape_capacity_page(&raw) {
                if let Some(max_mib) = cap.main_max_mib.filter(|&v| v > 0) {
                    id.native_capacity_bytes = Some(max_mib * 1024 * 1024);
                }
            }
        }
    }

    if id.cartridge_serial.is_some() || id.native_capacity_bytes.is_some() || id.density_code.is_some() {
        Some(id)
    } else {
        None
    }
}

pub fn probe_tape_identity(tape_dev: &str) -> Option<TapeIdentity> {
    let sg = open_sg_readonly(tape_dev)?;
    probe_tape_identity_fd(sg.as_raw_fd())
}

pub fn probe_tape_telemetry(tape_dev: &str) -> Option<TapeTelemetry> {
    let sg = open_sg_readonly(tape_dev)?;
    let fd = sg.as_raw_fd();

    let tape_alerts = scsi_log_sense_fd(fd, 0x2E)
        .and_then(|b| parse_tape_alert_page(&b))
        .unwrap_or_default();
    let device_stats = scsi_log_sense_fd(fd, 0x14)
        .and_then(|b| parse_device_stats_page(&b));
    let volume_stats = scsi_log_sense_fd(fd, 0x17)
        .and_then(|b| parse_volume_stats_page(&b));
    let cleaning_required = tape_alerts.iter().any(|a| a.code == 20 || a.code == 21);

    Some(TapeTelemetry { tape_alerts, device_stats, volume_stats, cleaning_required })
}

pub fn get_tape_capacity_bytes(tape_dev: &str) -> Option<u64> {
    probe_tape_identity(tape_dev).and_then(|id| id.native_capacity_bytes)
}

pub fn get_tape_capacity_or_default(tape_dev: &str, override_gb: Option<u64>) -> u64 {
    get_tape_capacity_bytes(tape_dev)
        .or_else(|| override_gb.map(|g| g * 1024 * 1024 * 1024))
        .unwrap_or(12_000_000_000_000)
}

pub fn check_tape_gauge(tape_dev: &str, db_path: &str) -> std::io::Result<(u64, u64, u64)> {
    // 1. Rclone Cloud Targets
    if tape_dev.starts_with("rclone:") {
        let mut used_capacity = ALIGNMENT as u64;
        let mut active_data = 0;
        if Path::new(db_path).exists() {
            if let Ok(conn) = Connection::open(db_path) {
                let mut hasher = blake3::Hasher::new();
                hasher.update(tape_dev.as_bytes());
                let uuid_bytes: [u8; 16] = hasher.finalize().as_bytes()[0..16].try_into().unwrap();
                let tape_uuid_hex = uuid_bytes.iter().map(|b| format!("{:02x}", b)).collect::<String>();
                
                let query_eof = "SELECT COALESCE(MAX(tape_offset + ((compressed_size + 4095) / 4096) * 4096 + 4096 + (COALESCE(ext_blocks, 0) * 4096)), 4096) FROM catalog WHERE tape_uuid = ?1";
                if let Ok(max_used) = conn.query_row(query_eof, params![tape_uuid_hex], |row| row.get::<_, i64>(0)) { used_capacity = max_used as u64; }

                let query_active = "SELECT COALESCE(SUM(((compressed_size + 4095) / 4096) * 4096 + 4096), 0) FROM catalog c1 INNER JOIN (SELECT file_path, MAX(version) as max_ver FROM catalog GROUP BY file_path) c2 ON c1.file_path = c2.file_path AND c1.version = c2.max_ver WHERE tape_uuid = ?1";
                if let Ok(act_data) = conn.query_row(query_active, params![tape_uuid_hex], |row| row.get::<_, i64>(0)) { active_data = act_data as u64; }
            }
        }
        return Ok((used_capacity, 1_125_899_906_842_624, active_data)); 
    }

    let meta = std::fs::metadata(tape_dev).map_err(|e| {
        std::io::Error::new(std::io::ErrorKind::NotFound, format!("Tape '{}' not found: {}", tape_dev, e))
    })?;

    let is_block_dev = (meta.mode() & libc::S_IFMT) == libc::S_IFBLK;
    let is_char_dev = (meta.mode() & libc::S_IFMT) == libc::S_IFCHR;

    // 2. Physical SCSI Tape Targets (Character Device)
    if is_char_dev {
        let lto_capacity = get_tape_capacity_or_default(tape_dev, None);
        let mut used_capacity = ALIGNMENT as u64;
        let active_data = 0; // Unused for now to prevent compiler warnings
        
        if Path::new(db_path).exists() {
            if let Ok(conn) = Connection::open(db_path) {
                let tape_uuid_hex: Result<String, _> = conn.query_row(
                    "SELECT tape_uuid FROM tapes WHERE device_path = ?1", 
                    params![tape_dev], |row| row.get(0)
                );
                if let Ok(uuid) = tape_uuid_hex {
                    let query = "SELECT COALESCE(MAX(tape_offset + ((compressed_size + 4095) / 4096) * 4096 + 4096 + (COALESCE(ext_blocks, 0) * 4096)), 4096) FROM catalog WHERE tape_uuid = ?1";
                    if let Ok(max_used) = conn.query_row(query, params![uuid], |row| row.get::<_, i64>(0)) { 
                        used_capacity = max_used as u64; 
                    }
                }
            }
        }
        return Ok((used_capacity, lto_capacity, active_data));
    }

    // 3. Local Block Devices (.img files, /dev/sdb)
    let total_capacity = if is_block_dev {
        let mut file = File::open(tape_dev)?;
        file.seek(SeekFrom::End(0)).unwrap_or(meta.len())
    } else {
        meta.len() // Respect the actual fallocate size of the .img file
    };

    let mut used_capacity = ALIGNMENT as u64; 
    let mut active_data = 0;

    // Logic: If the DB exists, calculate "Used" space by finding the highest offset written.
    if Path::new(db_path).exists() {
        if let Ok(conn) = Connection::open(db_path) {
            if let Ok(mut file) = File::open(tape_dev) {
                let mut vol_buf = [0u8; ALIGNMENT];
                if file.read_exact(&mut vol_buf).is_ok() {
                    let vol_header: VolumeHeader = *bytemuck::from_bytes(&vol_buf);
                    if &vol_header.magic_bytes == b"USTDVOL\0" {
                        let tape_uuid_hex = vol_header.volume_uuid.iter().map(|b| format!("{:02x}", b)).collect::<String>();
                        
                        let query_eof = "SELECT COALESCE(MAX(tape_offset + ((compressed_size + 4095) / 4096) * 4096 + 4096 + (COALESCE(ext_blocks, 0) * 4096)), 4096) FROM catalog WHERE tape_uuid = ?1";
                        if let Ok(max_used) = conn.query_row(query_eof, params![tape_uuid_hex], |row| row.get::<_, i64>(0)) { 
                            used_capacity = max_used as u64; 
                        }

                        let query_active = "SELECT COALESCE(SUM(((compressed_size + 4095) / 4096) * 4096 + 4096), 0) FROM catalog c1 INNER JOIN (SELECT file_path, MAX(version) as max_ver FROM catalog GROUP BY file_path) c2 ON c1.file_path = c2.file_path AND c1.version = c2.max_ver WHERE tape_uuid = ?1";
                        if let Ok(act_data) = conn.query_row(query_active, params![tape_uuid_hex], |row| row.get::<_, i64>(0)) { 
                            active_data = act_data as u64; 
                        }
                    }
                }
            }
        }
    } else if !is_block_dev && !is_char_dev {
        // Only if DB is missing and it's a file, assume it's full
        used_capacity = std::cmp::max(meta.len(), ALIGNMENT as u64);
        active_data = used_capacity; 
    }

    if tape_dev.starts_with("/dev/sr") || tape_dev.starts_with("/dev/cdrom") {
        // Optical discs are strictly read-only media.
        // Mock them as exactly 100% full so the allocation engine skips them for writes.
        used_capacity = total_capacity;
    }

    used_capacity = std::cmp::min(used_capacity, total_capacity);
    Ok((used_capacity, total_capacity, active_data))
}

pub fn print_tape_gauge(tape_dev: &str, db_path: &str, config: Option<&Arc<HuskConfig>>) {
    let is_char_dev = std::fs::metadata(tape_dev)
        .map(|m| (m.mode() & libc::S_IFMT) == libc::S_IFCHR)
        .unwrap_or(false);

    match check_tape_gauge(tape_dev, db_path) {
        Ok((used, total, active)) => {
            let total = if is_char_dev {
                config
                    .and_then(|c| c.default_tape_capacity_gb)
                    .map(|g| get_tape_capacity_bytes(tape_dev).unwrap_or(g * 1024 * 1024 * 1024))
                    .unwrap_or(total)
            } else {
                total
            };
            let percent = if total > 0 { (used as f64 / total as f64) * 100.0 } else { 0.0 };
            let bar_len = 40;
            let filled = ((percent / 100.0) * bar_len as f64).round() as usize;
            let filled = filled.clamp(0, bar_len);
            let empty = bar_len - filled;
            let bar = format!("[{}{}]", "█".repeat(filled), "░".repeat(empty));

            let wasteland = used.saturating_sub(active);
            let wasteland_pct = if used > 0 { (wasteland as f64 / used as f64) * 100.0 } else { 0.0 };

            info!("Volume Health ({}):", tape_dev);
            if is_char_dev {
                if let Some(id) = probe_tape_identity(tape_dev) {
                    info!(
                        "   Cartridge Serial: {} | Media: {}{}",
                        id.cartridge_serial.as_deref().unwrap_or("UNKNOWN"),
                        id.media_generation.as_deref().unwrap_or("UNKNOWN"),
                        id.density_code.map(|d| format!(" (Density 0x{:02X})", d)).unwrap_or_default()
                    );
                }
            }
            info!("   {} {:.2}% Written", bar, percent);
            info!("   Capacity: {} / {} total", format_bytes(used), format_bytes(total));
            info!("   Reclaimable Space: {} ({:.1}% of used space is deleted/old versions)", format_bytes(wasteland), wasteland_pct);

            if is_char_dev {
                if let Some(tel) = probe_tape_telemetry(tape_dev) {
                    if let Some(ref ds) = tel.device_stats {
                        info!(
                            "   Drive Stats: Head Hours={} | Power-On Hours={} | Hours Since Clean={} | Cleans={}",
                            ds.head_hours.map(|v| v.to_string()).unwrap_or_else(|| "n/a".into()),
                            ds.power_on_hours.map(|v| v.to_string()).unwrap_or_else(|| "n/a".into()),
                            ds.hours_since_clean.map(|v| v.to_string()).unwrap_or_else(|| "n/a".into()),
                            ds.lifetime_cleans.map(|v| v.to_string()).unwrap_or_else(|| "n/a".into()),
                        );
                    }
                    if let Some(ref vs) = tel.volume_stats {
                        info!(
                            "   Volume Stats: Mounts={} | Write Retries={} | Unrecov Write={} | Read Retries={} | Unrecov Read={}",
                            vs.mount_count.map(|v| v.to_string()).unwrap_or_else(|| "n/a".into()),
                            vs.write_retries.map(|v| v.to_string()).unwrap_or_else(|| "n/a".into()),
                            vs.unrecovered_write_errors.map(|v| v.to_string()).unwrap_or_else(|| "n/a".into()),
                            vs.read_retries.map(|v| v.to_string()).unwrap_or_else(|| "n/a".into()),
                            vs.unrecovered_read_errors.map(|v| v.to_string()).unwrap_or_else(|| "n/a".into()),
                        );
                    }
                    if tel.cleaning_required {
                        warn!("!!CLEANING REQUIRED: Tape drive reports cleaning needed on '{}'", tape_dev);
                    }
                    for alert in &tel.tape_alerts {
                        if alert.critical {
                            error!("!!TapeAlert [{}]: {}", alert.code, alert.label);
                        } else {
                            warn!("!!TapeAlert [{}]: {}", alert.code, alert.label);
                        }
                    }
                    if tel.cleaning_required || !tel.tape_alerts.is_empty() {
                        if let Some(cfg) = config {
                            let codes: Vec<u16> = tel.tape_alerts.iter().map(|a| a.code).collect();
                            SidecarBridge::new(cfg).send_event(json!({
                                "event": "TAPE_HEALTH_WARNING",
                                "device": tape_dev,
                                "cleaning_required": tel.cleaning_required,
                                "tape_alerts": codes
                            }));
                        }
                    }
                }
            }

            if percent >= 95.0 {
                error!("!!WARNING: Tape capacity is critically low!");
            }
            if wasteland_pct >= 40.0 && used > (total / 4) {
                info!(" TIP: Reclaimable Space is high. Consider running a Repacker to reclaim space.");
            }
        }
        Err(e) => error!(" Failed to read Volume Health: {}", e),
    }
}

// ---------------------------------------------------------
// Linux MTIO (Magnetic Tape I/O) Definitions
// ---------------------------------------------------------
#[repr(C)]
pub struct mtop {
    pub mt_op: libc::c_short,
    pub mt_count: libc::c_int,
}

pub const MTIOCTOP: libc::c_ulong = 0x40086d01;
pub const MTREW: libc::c_short = 6;    // Rewind tape
pub const MTWEOF: libc::c_short = 5;   // Write filemark
#[allow(dead_code)]
pub const MTOFFL: libc::c_short = 7;   // Rewind and put drive offline (eject)
pub const MTFSF: libc::c_short = 1;    // Forward space over filemark
pub const MTEOM: libc::c_short = 12;   // Space to end of recorded data

pub const MTSETBLK: libc::c_short = 20; // Set block length (0 = variable block mode)

pub fn send_mtio_cmd(fd: i32, op: libc::c_short, count: libc::c_int) -> std::io::Result<()> {
    let mut mt_cmd = mtop { mt_op: op, mt_count: count };
    let ret = unsafe { libc::ioctl(fd, MTIOCTOP, &mut mt_cmd) };
    if ret < 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[allow(dead_code)]
pub fn load_unload_cdb(load: bool, reten: bool, immed: bool) -> [u8; 6] {
    let flags = (if reten { 0x02 } else { 0 }) | (if load { 0x01 } else { 0 });
    [0x1B, if immed { 0x01 } else { 0x00 }, 0x00, 0x00, flags, 0x00]
}

fn scsi_request_sense(fd: i32) -> Option<(u8, u8, u8)> {
    let mut buf = [0u8; 64];
    let cdb = [0x03, 0x00, 0x00, 0x00, buf.len() as u8, 0x00];
    let n = sg_io_cmd(fd, &cdb, SG_DXFER_FROM_DEV, &mut buf, 10_000).ok()?;
    parse_scsi_sense(&buf[..n])
}

/// Flush buffered writes on a physical tape device, write a terminating filemark,
/// verify drive buffer synchronization via SCSI WRITE FILEMARKS(0), and check close(2).
pub fn flush_and_close_tape(file: File) -> std::io::Result<()> {
    let fd = file.as_raw_fd();

    if let Err(e) = file.sync_all() {
        if e.raw_os_error() != Some(libc::EINVAL) {
            let _ = unsafe { libc::close(file.into_raw_fd()) };
            return Err(e);
        }
    }

    if let Err(e) = send_mtio_cmd(fd, MTWEOF, 1) {
        let sense = scsi_request_sense(fd)
            .map(|(sk, asc, ascq)| format!(" (SK=0x{:02X} ASC=0x{:02X} ASCQ=0x{:02X})", sk, asc, ascq))
            .unwrap_or_default();
        let _ = unsafe { libc::close(file.into_raw_fd()) };
        return Err(std::io::Error::new(
            e.kind(),
            format!("Tape MTWEOF flush failed: {}{}", e, sense),
        ));
    }

    // Force drive hardware write buffer sync (count=0, Immed=0) so deferred write errors fail loudly
    let sync_cdb = [0x10, 0x00, 0x00, 0x00, 0x00, 0x00];
    if let Err(e) = sg_io_cmd(fd, &sync_cdb, SG_DXFER_NONE, &mut [], 300_000) {
        // Ignore ENOTTY/EINVAL if fd doesn't pass SG_IO, fail loudly on SCSI/media errors
        if !matches!(e.raw_os_error(), Some(libc::ENOTTY) | Some(libc::EINVAL)) {
            let _ = unsafe { libc::close(file.into_raw_fd()) };
            return Err(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!("Tape deferred-write buffer sync failed: {}", e),
            ));
        }
    }

    let raw_fd = file.into_raw_fd();
    let rc = unsafe { libc::close(raw_fd) };
    if rc < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Safely unload/eject a tape cartridge with the Reten bit explicitly 0 (or MTOFFL fallback).
#[allow(dead_code)]
pub fn eject_tape_fd(fd: i32) -> std::io::Result<()> {
    let cdb = load_unload_cdb(false, false, false);
    match sg_io_cmd(fd, &cdb, SG_DXFER_NONE, &mut [], 300_000) {
        Ok(_) => Ok(()),
        Err(e) if matches!(e.raw_os_error(), Some(libc::ENOTTY) | Some(libc::EINVAL)) => {
            send_mtio_cmd(fd, MTOFFL, 1)
        }
        Err(e) => Err(e),
    }
}

#[allow(dead_code)]
pub fn eject_tape(tape_dev: &str) -> std::io::Result<()> {
    let file = OpenOptions::new().read(true).open(tape_dev)?;
    eject_tape_fd(file.as_raw_fd())
}

// ---------------------------------------------------------
// Helper: Safe Tape Opener with O_DIRECT Fallback
// ---------------------------------------------------------
pub fn open_tape_device(tape_dev: &str, read: bool, write: bool, create: bool, use_direct_io: bool) -> std::io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.read(read).write(write).create(create);

    // Detect character devices (e.g., /dev/nst0 physical SCSI tape)
    let is_char_dev = std::fs::metadata(tape_dev)
        .map(|m| (m.mode() & libc::S_IFMT) == libc::S_IFCHR)
        .unwrap_or(false);

    // O_DIRECT on Linux `st` character devices requires exact block size matching.
    // We disable it here to let the kernel handle SCSI frame buffering safely.
    let is_optical = tape_dev.starts_with("/dev/sr") || tape_dev.starts_with("/dev/cdrom");
    let effective_direct = if is_char_dev || is_optical { false } else { use_direct_io };

    let file = if effective_direct {
        opts.custom_flags(libc::O_DIRECT);
        match opts.open(tape_dev) {
            Ok(file) => file,
            Err(e) if e.raw_os_error() == Some(libc::EINVAL) => {
                error!("!!O_DIRECT is unsupported on '{}'. Falling back to buffered I/O. (Set DISABLE_O_DIRECT=1 to silence this)", tape_dev);
                let mut fallback_opts = OpenOptions::new();
                fallback_opts.read(read).write(write).create(create);
                fallback_opts.open(tape_dev)?
            }
            Err(e) => return Err(e), // Bubble up other errors (e.g., Permission Denied)
        }
    } else {
        opts.open(tape_dev)?
    };

    // Force variable block mode so our 4KB-aligned, variable-length writes
    // never collide with a drive that powered on in fixed-block mode.
    if is_char_dev {
        if let Err(e) = send_mtio_cmd(file.as_raw_fd(), MTSETBLK, 0) {
            error!("!!Could not set variable block mode on '{}': {}. Continuing with drive's current block size.", tape_dev, e);
        }
    }

    Ok(file)
}

#[repr(C)]
struct BlkZoneRange {
    sector: u64,
    nr_sectors: u64,
}
const BLKRESETZONE: libc::c_ulong = 0x40101283; // _IOW(0x12, 131, struct blk_zone_range)

pub fn format_tape(tape_dev: &str, use_direct_io: bool) -> std::io::Result<()> {
    info!("Formatting Volume '{}'...", tape_dev);
    let mut tape = open_tape_device(tape_dev, false, true, true, use_direct_io)?;

    let meta = std::fs::metadata(tape_dev)?;
    let is_char_dev = (meta.mode() & libc::S_IFMT) == libc::S_IFCHR;
    let is_block_dev = (meta.mode() & libc::S_IFMT) == libc::S_IFBLK;

    if is_char_dev {
        info!("📼 Physical Tape Drive detected. Issuing SCSI Rewind (MTREW)...");
        if let Err(e) = send_mtio_cmd(tape.as_raw_fd(), MTREW, 1) {
            error!("!!Tape rewind failed: {}. Ensure device is ready.", e);
        }
    } else if is_block_dev {
        let dev_name = Path::new(tape_dev).file_name().and_then(|n| n.to_str()).unwrap_or("");
        let zoned_sys = format!("/sys/block/{}/queue/zoned", dev_name);
        if let Ok(zoned_mode) = std::fs::read_to_string(&zoned_sys) {
            let mode = zoned_mode.trim();
            if mode == "host-managed" || mode == "host-aware" {
                let total_bytes = tape.seek(SeekFrom::End(0))?;
                let mut range = BlkZoneRange {
                    sector: 0,
                    nr_sectors: total_bytes / 512,
                };
                info!("Zoned block device ({}) detected. Resetting zones via BLKRESETZONE...", mode);
                let ret = unsafe { libc::ioctl(tape.as_raw_fd(), BLKRESETZONE, &mut range) };
                if ret < 0 {
                    let err = std::io::Error::last_os_error();
                    error!("!!BLKRESETZONE failed on '{}': {}", tape_dev, err);
                    return Err(err);
                }
            }
        }
    }

    let new_uuid = Uuid::new_v4();
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() as i64;

    let vol_header = VolumeHeader {
        magic_bytes: *b"USTDVOL\0",
        format_version: 1,
        flags: 0,
        reserved_pad1: 0,
        volume_uuid: *new_uuid.as_bytes(),
        created_at: now,
        label: [0; 32], // Blank label for now
        reserved_pad2: [0; 4024],
    };

    let mut io_buf = AlignedBuffer::new(ALIGNMENT);
    io_buf.as_mut_slice().copy_from_slice(bytemuck::bytes_of(&vol_header));

    tape.seek(SeekFrom::Start(0))?;
    tape.write_all(io_buf.as_slice())?;
    if is_char_dev {
        flush_and_close_tape(tape)?;
    } else {
        tape.sync_all()?;
    }

    info!("Volume formatted successfully! UUID: {}", new_uuid);
    Ok(())
}

// ---------------------------------------------------------
// 2. Aligned Memory Buffer (Crucial for O_DIRECT)
// ---------------------------------------------------------
pub struct AlignedBuffer {
    ptr: *mut u8,
    layout: Layout,
    pub capacity: usize,
}

impl AlignedBuffer {
    pub fn new(capacity: usize) -> Self {
        let capacity = if capacity % ALIGNMENT == 0 {
            capacity
        } else {
            capacity + ALIGNMENT - (capacity % ALIGNMENT)
        };

        let layout = Layout::from_size_align(capacity, ALIGNMENT).unwrap();
        let ptr = unsafe { alloc_zeroed(layout) };
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }

        Self { ptr, layout, capacity }
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.capacity) }
    }

    pub fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.capacity) }
    }
}

impl Drop for AlignedBuffer {
    fn drop(&mut self) {
        unsafe { dealloc(self.ptr, self.layout) }
    }
}
// ---------------------------------------------------------
// Helper: Read the real SCSI Unit Serial Number (VPD Page 0x80)
// ---------------------------------------------------------
pub fn get_vpd_serial(sys_device_path: &str) -> Option<String> {
    let vpd_path = format!("{}/vpd_pg80", sys_device_path);
    let data = std::fs::read(&vpd_path).ok()?;

    // VPD Page 0x80 layout: [0]=periph qualifier/type, [1]=page code (0x80),
    // [2..4]=page length (big-endian u16), [4..]=ASCII serial number.
    if data.len() < 4 || data[1] != 0x80 {
        return None;
    }
    let page_len = u16::from_be_bytes([data[2], data[3]]) as usize;
    let end = (4 + page_len).min(data.len());
    if end <= 4 {
        return None;
    }
    let serial = String::from_utf8_lossy(&data[4..end]).trim().to_string();
    if serial.is_empty() { None } else { Some(serial) }
}

// ---------------------------------------------------------
// Helper: Extract Hardware Drive Serial Number
// ---------------------------------------------------------
pub fn get_drive_serial(tape_dev: &str) -> String {
    if !tape_dev.starts_with("/dev/") { return "VIRTUAL_IMAGE".to_string(); }
    
    let dev_name = std::path::Path::new(tape_dev)
        .file_name().unwrap_or_default().to_string_lossy();
    
    // 1. Check for physical SCSI Tape Drives (e.g., /dev/nst0)
    if dev_name.starts_with("nst") || dev_name.starts_with("st") {
        let sys_device_path = format!("/sys/class/scsi_tape/{}/device", dev_name);

        // Prefer the real Unit Serial Number (VPD page 0x80) so two drives
        // sharing the same model/persona are never confused with each other.
        if let Some(serial) = get_vpd_serial(&sys_device_path) {
            return serial;
        }

        error!("!!No VPD Serial Number (page 0x80) exposed for '{}'. Falling back to model string - identical drive models cannot be told apart.", tape_dev);
        return std::fs::read_to_string(format!("{}/model", sys_device_path))
            .unwrap_or_else(|_| "SCSI_TAPE_DRIVE".to_string())
            .trim().to_string();
    }
    
    // 2. Check for standard Block Devices (e.g., /dev/sdb)
    let parent_dev = dev_name.trim_end_matches(char::is_numeric);
    let sys_path = format!("/sys/block/{}/device/serial", parent_dev);
    
    match std::fs::read_to_string(&sys_path) {
        Ok(serial) => serial.trim().to_string(),
        Err(_) => "UNKNOWN_HARDWARE".to_string(),
    }
}
// ---------------------------------------------------------
// Helper: Check Hot Tier SSD Usage (High-Water Mark)
// ---------------------------------------------------------
pub fn get_disk_usage(path: &str) -> std::io::Result<(u64, u64)> {
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let c_path = std::ffi::CString::new(path)?;
    let ret = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if ret == 0 {
        let total = stat.f_blocks as u64 * stat.f_frsize as u64;
        let free = stat.f_bavail as u64 * stat.f_frsize as u64;
        let used = total.saturating_sub(free);
        Ok((used, total))
    } else {
        Err(std::io::Error::last_os_error())
    }
}

// ---------------------------------------------------------
// Used-Tape Media Certification (blake3 XOF + Log Page 0x02)
// ---------------------------------------------------------
fn read_write_error_counters(tape_dev: &str) -> Option<WriteErrorCounters> {
    let sg = open_sg_readonly(tape_dev)?;
    let raw = scsi_log_sense_fd(sg.as_raw_fd(), 0x02)?;
    parse_write_error_counters_page(&raw)
}

pub fn certify_tape(tape_dev: &str, size_gb: u64, use_direct_io: bool) -> std::io::Result<()> {
    if size_gb == 0 {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "size_gb must be >= 1"));
    }

    let meta = std::fs::metadata(tape_dev)?;
    let is_char_dev = (meta.mode() & libc::S_IFMT) == libc::S_IFCHR;

    let before_counters = if is_char_dev { read_write_error_counters(tape_dev) } else { None };
    let before_alerts = if is_char_dev {
        probe_tape_telemetry(tape_dev).map(|t| t.tape_alerts).unwrap_or_default()
    } else {
        Vec::new()
    };

    if is_char_dev {
        if let Some(id) = probe_tape_identity(tape_dev) {
            info!(
                "[Certify] Target '{}' | Serial: {} | Media: {}",
                tape_dev,
                id.cartridge_serial.as_deref().unwrap_or("UNKNOWN"),
                id.media_generation.as_deref().unwrap_or("UNKNOWN")
            );
        }
    }

    let total_bytes = size_gb
        .checked_mul(1024 * 1024 * 1024)
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "size_gb overflow"))?;

    info!("[Certify] Streaming {} GiB of incompressible BLAKE3 XOF test pattern to '{}'...", size_gb, tape_dev);
    let mut tape = open_tape_device(tape_dev, true, true, false, use_direct_io)?;
    if is_char_dev {
        send_mtio_cmd(tape.as_raw_fd(), MTREW, 1)?;
    } else {
        tape.seek(SeekFrom::Start(0))?;
    }

    let mut hasher = blake3::Hasher::new();
    hasher.update(b"HUSKHOARD_CERTIFY_V1");
    let mut xof = hasher.finalize_xof();

    let mut buf = AlignedBuffer::new(256 * 1024);
    let mut remaining = total_bytes;
    let mut write_err: Option<std::io::Error> = None;

    while remaining > 0 {
        let chunk = std::cmp::min(remaining, buf.capacity as u64) as usize;
        xof.fill(&mut buf.as_mut_slice()[..chunk]);
        if let Err(e) = tape.write_all(&buf.as_slice()[..chunk]) {
            write_err = Some(e);
            break;
        }
        remaining -= chunk as u64;
    }

    if write_err.is_none() {
        if is_char_dev {
            if let Err(e) = flush_and_close_tape(tape) {
                write_err = Some(e);
            }
        } else if let Err(e) = tape.sync_all() {
            write_err = Some(e);
        }
    } else {
        drop(tape);
    }

    // Rewind tape back to BOT after certification if physical tape
    if is_char_dev {
        if let Ok(f) = OpenOptions::new().read(true).open(tape_dev) {
            let _ = send_mtio_cmd(f.as_raw_fd(), MTREW, 1);
        }
    }

    let after_counters = if is_char_dev { read_write_error_counters(tape_dev) } else { None };
    let after_alerts = if is_char_dev {
        probe_tape_telemetry(tape_dev).map(|t| t.tape_alerts).unwrap_or_default()
    } else {
        Vec::new()
    };

    let mut quarantine = write_err.is_some();
    if let (Some(b), Some(a)) = (&before_counters, &after_counters) {
        let uncorrected_delta = a.uncorrected_errors.saturating_sub(b.uncorrected_errors);
        let rewrites_delta = a.total_rewrites.saturating_sub(b.total_rewrites);
        let corrected_delta = a.total_corrected.saturating_sub(b.total_corrected);
        info!(
            "[Certify] SCSI Write Error Log (0x02) Delta -> Uncorrected: {}, Rewrites/Retries: {}, Corrected: {}",
            uncorrected_delta, rewrites_delta, corrected_delta
        );
        if uncorrected_delta > 0 {
            quarantine = true;
        }
    } else if is_char_dev {
        warn!("[Certify] Could not read SCSI Log Page 0x02 via /dev/sg*; relying on I/O flush status.");
    }

    for alert in &after_alerts {
        let was_present = before_alerts.iter().any(|b| b.code == alert.code);
        if !was_present || alert.critical {
            warn!("[Certify] TapeAlert [{}]: {}", alert.code, alert.label);
        }
        if matches!(alert.code, 3 | 4 | 6 | 7 | 15 | 52 | 53) {
            quarantine = true;
        }
    }

    if let Some(ref e) = write_err {
        error!("[Certify] Write/flush failed: {}", e);
    }

    if quarantine {
        error!("[Certify] RESULT: QUARANTINE — '{}' failed media certification.", tape_dev);
        return Err(std::io::Error::new(
            std::io::ErrorKind::Other,
            format!("Tape '{}' failed certification (QUARANTINE)", tape_dev),
        ));
    }

    info!("[Certify] RESULT: PASS — '{}' certified for {} GiB.", tape_dev, size_gb);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mode_sense_6_and_10_decode_lto_density_codes() {
        // MODE SENSE (6): len=0x0B, med=0x00, WP=0, bd_len=8, density=0x5E (LTO-8), blocks=0, blklen=0
        let ms6 = [0x0B, 0x00, 0x00, 0x08, 0x5E, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
        let info6 = parse_mode_sense_6(&ms6).unwrap();
        assert_eq!(info6.density_code, 0x5E);
        assert!(!info6.write_protected);
        assert_eq!(lto_density_info(info6.density_code), Some(("LTO-8", 12_000_000_000_000)));

        // MODE SENSE (10): len=0x000E, med=0x00, WP=0x80, bd_len=0x0008, density=0x60 (LTO-9), blklen=4096
        let ms10 = [
            0x00, 0x0E, 0x00, 0x80, 0x00, 0x00, 0x00, 0x08,
            0x60, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00,
        ];
        let info10 = parse_mode_sense_10(&ms10).unwrap();
        assert_eq!(info10.density_code, 0x60);
        assert!(info10.write_protected);
        assert_eq!(info10.block_length, 4096);
        assert_eq!(lto_density_info(info10.density_code), Some(("LTO-9", 18_000_000_000_000)));

        // LTO-5 through LTO-7M mappings
        assert_eq!(lto_density_info(0x58), Some(("LTO-5", 1_500_000_000_000)));
        assert_eq!(lto_density_info(0x5A), Some(("LTO-6", 2_500_000_000_000)));
        assert_eq!(lto_density_info(0x5C), Some(("LTO-7", 6_000_000_000_000)));
        assert_eq!(lto_density_info(0x5D), Some(("LTO-7M", 9_000_000_000_000)));
    }

    #[test]
    fn read_attribute_decodes_mam_capacity_serial_and_type() {
        // Fixture: READ ATTRIBUTE (0x8C) response containing:
        //   0x0001 Max Capacity in Partition = 11_444_092 MiB (~12 TB)
        //   0x0400 Medium Manufacturer = "FUJIFILM"
        //   0x0401 Medium Serial Number = "HUSK123456"
        //   0x0405 Medium Density Code = 0x5E (LTO-8)
        //   0x0408 Medium Type = 0x00 (Data cartridge)
        let mut payload = Vec::new();
        // 0x0001 (8 bytes)
        payload.extend_from_slice(&[0x00, 0x01, 0x01, 0x00, 0x08]);
        payload.extend_from_slice(&11_444_092u64.to_be_bytes());
        // 0x0400 (8 bytes)
        payload.extend_from_slice(&[0x04, 0x00, 0x41, 0x00, 0x08]);
        payload.extend_from_slice(b"FUJIFILM");
        // 0x0401 (12 bytes, space padded)
        payload.extend_from_slice(&[0x04, 0x01, 0x41, 0x00, 0x0C]);
        payload.extend_from_slice(b"HUSK123456  ");
        // 0x0405 (1 byte)
        payload.extend_from_slice(&[0x04, 0x05, 0x01, 0x00, 0x01, 0x5E]);
        // 0x0408 (1 byte)
        payload.extend_from_slice(&[0x04, 0x08, 0x01, 0x00, 0x01, 0x00]);

        let mut resp = (payload.len() as u32).to_be_bytes().to_vec();
        resp.extend_from_slice(&payload);

        let mam = parse_read_attribute(&resp).unwrap();
        assert_eq!(mam.max_capacity_mib, Some(11_444_092));
        assert_eq!(mam.medium_manufacturer.as_deref(), Some("FUJIFILM"));
        assert_eq!(mam.medium_serial.as_deref(), Some("HUSK123456"));
        assert_eq!(mam.medium_density_code, Some(0x5E));
        assert_eq!(mam.medium_type, Some(0x00));
    }

    #[test]
    fn log_sense_tape_alert_and_stats_parsers_decode_fixtures() {
        // Log Page 0x2E (TapeAlert): flag 0x0002=0, flag 0x0014 (20 Clean now)=1, flag 0x0015 (21 Clean periodic)=1
        let ta_params = [
            0x00, 0x02, 0x03, 0x01, 0x00,
            0x00, 0x14, 0x03, 0x01, 0x01,
            0x00, 0x15, 0x03, 0x01, 0x01,
        ];
        let mut ta_page = vec![0x2E, 0x00];
        ta_page.extend_from_slice(&(ta_params.len() as u16).to_be_bytes());
        ta_page.extend_from_slice(&ta_params);
        let alerts = parse_tape_alert_page(&ta_page).unwrap();
        assert_eq!(alerts.len(), 2);
        assert_eq!(alerts[0].code, 20);
        assert!(alerts[0].critical);
        assert_eq!(alerts[1].code, 21);

        // Log Page 0x14 (Device Statistics): cleans=4, power_on=1200, head_hours=340, hours_since_clean=95
        let ds_params = [
            0x00, 0x01, 0x40, 0x02, 0x00, 0x04,
            0x00, 0x02, 0x40, 0x04, 0x00, 0x00, 0x04, 0xB0,
            0x00, 0x03, 0x40, 0x04, 0x00, 0x00, 0x01, 0x54,
            0x00, 0x09, 0x40, 0x02, 0x00, 0x5F,
        ];
        let mut ds_page = vec![0x14, 0x00];
        ds_page.extend_from_slice(&(ds_params.len() as u16).to_be_bytes());
        ds_page.extend_from_slice(&ds_params);
        let ds = parse_device_stats_page(&ds_page).unwrap();
        assert_eq!(ds.lifetime_cleans, Some(4));
        assert_eq!(ds.power_on_hours, Some(1200));
        assert_eq!(ds.head_hours, Some(340));
        assert_eq!(ds.hours_since_clean, Some(95));

        // Log Page 0x17 (Volume Statistics): mounts=12, unrecovered write=0, unrecovered read=1
        let vs_params = [
            0x00, 0x02, 0x40, 0x02, 0x00, 0x0C,
            0x00, 0x05, 0x40, 0x02, 0x00, 0x00,
            0x00, 0x0A, 0x40, 0x02, 0x00, 0x01,
        ];
        let mut vs_page = vec![0x17, 0x00];
        vs_page.extend_from_slice(&(vs_params.len() as u16).to_be_bytes());
        vs_page.extend_from_slice(&vs_params);
        let vs = parse_volume_stats_page(&vs_page).unwrap();
        assert_eq!(vs.mount_count, Some(12));
        assert_eq!(vs.unrecovered_write_errors, Some(0));
        assert_eq!(vs.unrecovered_read_errors, Some(1));

        // Log Page 0x02 (Write Error Counters): rewrites=7, corrected=3, uncorrected=2
        let we_params = [
            0x00, 0x02, 0x60, 0x04, 0x00, 0x00, 0x00, 0x07,
            0x00, 0x03, 0x60, 0x04, 0x00, 0x00, 0x00, 0x03,
            0x00, 0x06, 0x60, 0x04, 0x00, 0x00, 0x00, 0x02,
        ];
        let mut we_page = vec![0x02, 0x00];
        we_page.extend_from_slice(&(we_params.len() as u16).to_be_bytes());
        we_page.extend_from_slice(&we_params);
        let we = parse_write_error_counters_page(&we_page).unwrap();
        assert_eq!(we.total_rewrites, 7);
        assert_eq!(we.total_corrected, 3);
        assert_eq!(we.uncorrected_errors, 2);
    }

    #[test]
    fn sense_and_load_unload_cdb_behave_as_specified() {
        // Fixed sense: SK=0x03 MEDIUM ERROR, ASC=0x0C, ASCQ=0x00 (Write error)
        let mut fixed = [0u8; 18];
        fixed[0] = 0x70;
        fixed[2] = 0x03;
        fixed[12] = 0x0C;
        fixed[13] = 0x00;
        assert_eq!(parse_scsi_sense(&fixed), Some((0x03, 0x0C, 0x00)));

        // Descriptor sense: SK=0x06 UNIT ATTENTION, ASC=0x28, ASCQ=0x00
        let desc = [0x72, 0x06, 0x28, 0x00];
        assert_eq!(parse_scsi_sense(&desc), Some((0x06, 0x28, 0x00)));

        // Eject CDB must have Reten bit (byte 4 bit 1) and Load bit (byte 4 bit 0) == 0
        let eject_cdb = load_unload_cdb(false, false, false);
        assert_eq!(eject_cdb, [0x1B, 0x00, 0x00, 0x00, 0x00, 0x00]);
        assert_eq!(eject_cdb[4] & 0x02, 0);
    }
}
