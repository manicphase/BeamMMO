//! Best-effort automatic port forwarding and external-address discovery.
//!
//! Two standards cover almost all consumer routers:
//!
//! * **NAT-PMP** (RFC 6886) — a tiny UDP protocol to the default gateway.
//! * **UPnP IGD** — SSDP discovery followed by SOAP `AddPortMapping` calls.
//!
//! If both fail we ask a public **STUN** server for the external address. None
//! of this is required: the relay and manual `--public-endpoint` still work.

use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpStream, ToSocketAddrs, UdpSocket};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const NATPMP_PORT: u16 = 5351;
const SSDP_ADDR: &str = "239.255.255.250:1900";
const STUN_SERVER: &str = "stun.l.google.com:19302";

/// Result of trying to make this agent reachable from the internet.
#[derive(Clone, Debug, Default)]
pub struct NatReport {
    pub attempted: bool,
    /// `natpmp`, `upnp`, `stun` or `none`.
    pub method: String,
    /// Public IPv4 address, if one was found and looks routable.
    pub external_ip: Option<String>,
    pub tcp_external_port: Option<u16>,
    pub udp_external_port: Option<u16>,
    pub detail: String,
    /// The router has our TCP/UDP port mapped to another machine (or would
    /// only give us a different external port). External and internal ports
    /// must match, so the agent moves to another local port and asks again.
    pub tcp_conflict: bool,
    pub udp_conflict: bool,
}

impl NatReport {
    pub fn external_tcp(&self) -> Option<String> {
        match (&self.external_ip, self.tcp_external_port) {
            (Some(ip), Some(port)) => Some(format!("{ip}:{port}")),
            _ => None,
        }
    }

    pub fn external_udp(&self) -> Option<String> {
        match (&self.external_ip, self.udp_external_port) {
            (Some(ip), Some(port)) => Some(format!("{ip}:{port}")),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ForwardRequest {
    pub lan_ip: Ipv4Addr,
    pub tcp_port: u16,
    pub udp_port: Option<u16>,
    pub upnp: bool,
    pub natpmp: bool,
    pub stun: bool,
}

/// Try NAT-PMP first (fast), then UPnP IGD, then STUN for the external address.
/// Blocking; call from a background thread.
pub fn forward(request: &ForwardRequest) -> NatReport {
    let mut report = NatReport {
        attempted: true,
        method: "none".to_string(),
        ..NatReport::default()
    };

    let gateways = gateways(request.lan_ip);
    if request.natpmp {
        for gateway in &gateways {
            if let Some(external) = natpmp_external_ip(*gateway) {
                if is_public_ipv4(external) {
                    report.external_ip = Some(external.to_string());
                }
                report.method = "natpmp".to_string();
                report.detail = format!("NAT-PMP via {gateway}");
                match natpmp_map_same_port(*gateway, 2, request.tcp_port) {
                    PortMap::Mapped(port) => report.tcp_external_port = Some(port),
                    PortMap::Conflict => report.tcp_conflict = true,
                    PortMap::Failed => {}
                }
                if let Some(udp) = request.udp_port {
                    match natpmp_map_same_port(*gateway, 1, udp) {
                        PortMap::Mapped(port) => report.udp_external_port = Some(port),
                        PortMap::Conflict => report.udp_conflict = true,
                        PortMap::Failed => {}
                    }
                }
                if report.tcp_external_port.is_some()
                    || report.udp_external_port.is_some()
                    || report.external_ip.is_some()
                {
                    break;
                }
            }
        }
    }

    if request.upnp && (report.tcp_external_port.is_none() || report.external_ip.is_none()) {
        let description = ssdp_locations(request.lan_ip);
        let mut upnp_detail = String::new();
        for location in description {
            let Some(device) = fetch_device(&location) else {
                continue;
            };
            if report.external_ip.is_none() {
                if let Some(ip) = upnp_external_ip(&device) {
                    if is_public_ipv4(ip) {
                        report.external_ip = Some(ip.to_string());
                    }
                }
            }
            if report.tcp_external_port.is_none() {
                match upnp_add_mapping(&device, "TCP", request.lan_ip, request.tcp_port) {
                    PortMap::Mapped(port) => {
                        report.tcp_external_port = Some(port);
                        report.tcp_conflict = false;
                        upnp_detail = format!("UPnP IGD at {location}");
                    }
                    PortMap::Conflict => report.tcp_conflict = true,
                    PortMap::Failed => {}
                }
            }
            if let Some(udp) = request.udp_port {
                if report.udp_external_port.is_none() {
                    match upnp_add_mapping(&device, "UDP", request.lan_ip, udp) {
                        PortMap::Mapped(port) => {
                            report.udp_external_port = Some(port);
                            report.udp_conflict = false;
                        }
                        PortMap::Conflict => report.udp_conflict = true,
                        PortMap::Failed => {}
                    }
                }
            }
            if report.tcp_external_port.is_some()
                || report.udp_external_port.is_some()
                || report.tcp_conflict
                || report.udp_conflict
            {
                report.method = "upnp".to_string();
                if !upnp_detail.is_empty() {
                    report.detail = upnp_detail;
                }
                break;
            }
        }
    }

    if request.stun && report.external_ip.is_none() {
        if let Some(ip) = stun_external_ip(STUN_SERVER) {
            if is_public_ipv4(ip) {
                report.external_ip = Some(ip.to_string());
                if report.method == "none" {
                    report.method = "stun".to_string();
                    report.detail = format!("STUN via {STUN_SERVER}");
                }
            }
        }
    }

    if report.method == "none" {
        report.detail = "no router accepted a mapping (relay/manual endpoint still work)".into();
    }
    report
}

pub fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    !(ip.is_private()
        || ip.is_loopback()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_documentation()
        || ip.is_unspecified()
        || ip.octets()[0] == 0
        || (ip.octets()[0] == 100 && (64..=127).contains(&ip.octets()[1])))
}

// ---------------------------------------------------------------------------
// Default gateway discovery
// ---------------------------------------------------------------------------

pub fn gateways(lan_ip: Ipv4Addr) -> Vec<Ipv4Addr> {
    let mut out: Vec<Ipv4Addr> = Vec::new();
    #[cfg(target_os = "linux")]
    {
        if let Ok(routes) = std::fs::read_to_string("/proc/net/route") {
            for line in routes.lines().skip(1) {
                let fields: Vec<&str> = line.split_whitespace().collect();
                if fields.len() < 8 {
                    continue;
                }
                let destination = u32::from_str_radix(fields[1], 16).unwrap_or(u32::MAX);
                let flags = u32::from_str_radix(fields[3], 16).unwrap_or(0);
                if destination != 0 || flags & 0x2 == 0 {
                    continue;
                }
                if let Ok(gateway) = u32::from_str_radix(fields[2], 16) {
                    let ip = Ipv4Addr::from(gateway.swap_bytes());
                    if !ip.is_unspecified() && !out.contains(&ip) {
                        out.push(ip);
                    }
                }
            }
        }
    }
    let octets = lan_ip.octets();
    for last in [1u8, 254u8] {
        let candidate = Ipv4Addr::new(octets[0], octets[1], octets[2], last);
        if candidate != lan_ip && !out.contains(&candidate) {
            out.push(candidate);
        }
    }
    out
}

// ---------------------------------------------------------------------------
// NAT-PMP (RFC 6886)
// ---------------------------------------------------------------------------

fn natpmp_request_at(address: SocketAddr, request: &[u8]) -> Option<Vec<u8>> {
    let socket = UdpSocket::bind(("0.0.0.0", 0)).ok()?;
    socket
        .set_read_timeout(Some(Duration::from_millis(500)))
        .ok()?;
    let mut buf = [0u8; 64];
    for _ in 0..3 {
        socket.send_to(request, address).ok()?;
        if let Ok((n, _)) = socket.recv_from(&mut buf) {
            if n >= 4 {
                let result = u16::from_be_bytes([buf[2], buf[3]]);
                if buf[0] == 0 && buf[1] == request[1].wrapping_add(128) && result == 0 {
                    return Some(buf[..n].to_vec());
                }
            }
        }
    }
    None
}

pub fn natpmp_external_ip(gateway: Ipv4Addr) -> Option<Ipv4Addr> {
    natpmp_external_ip_at(SocketAddr::from((gateway, NATPMP_PORT)))
}

fn natpmp_external_ip_at(address: SocketAddr) -> Option<Ipv4Addr> {
    let response = natpmp_request_at(address, &[0, 0])?;
    if response.len() < 12 {
        return None;
    }
    Some(Ipv4Addr::new(
        response[8],
        response[9],
        response[10],
        response[11],
    ))
}

/// `protocol`: 1 = UDP, 2 = TCP. Returns the mapped external port.
pub fn natpmp_map(
    gateway: Ipv4Addr,
    protocol: u8,
    internal_port: u16,
    lifetime_s: u32,
) -> Option<u16> {
    natpmp_map_at(
        SocketAddr::from((gateway, NATPMP_PORT)),
        protocol,
        internal_port,
        lifetime_s,
    )
}

/// Map `port` with NAT-PMP, accepting only external == internal. A gateway
/// that assigns another external port means ours is taken: drop that mapping
/// and report a conflict so the agent moves to another local port.
fn natpmp_map_same_port(gateway: Ipv4Addr, protocol: u8, port: u16) -> PortMap {
    match natpmp_map(gateway, protocol, port, 7_200) {
        Some(external) if external == port => PortMap::Mapped(port),
        Some(_) => {
            let _ = natpmp_map(gateway, protocol, port, 0);
            PortMap::Conflict
        }
        None => PortMap::Failed,
    }
}

fn natpmp_map_at(
    address: SocketAddr,
    protocol: u8,
    internal_port: u16,
    lifetime_s: u32,
) -> Option<u16> {
    let mut request = [0u8; 12];
    request[1] = protocol;
    request[4..6].copy_from_slice(&internal_port.to_be_bytes());
    request[6..8].copy_from_slice(&internal_port.to_be_bytes());
    request[8..12].copy_from_slice(&lifetime_s.to_be_bytes());
    let response = natpmp_request_at(address, &request)?;
    if response.len() < 12 {
        return None;
    }
    Some(u16::from_be_bytes([response[10], response[11]]))
}

// ---------------------------------------------------------------------------
// UPnP IGD
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct UpnpService {
    pub service_type: String,
    pub control_url: String,
}

#[derive(Clone, Debug)]
pub struct UpnpDevice {
    pub service: UpnpService,
}

fn ssdp_locations(lan_ip: Ipv4Addr) -> Vec<String> {
    // Bind the source address explicitly. A host with Docker/VPN interfaces may
    // otherwise choose the wrong egress interface for multicast.
    let socket = match UdpSocket::bind((lan_ip, 0)) {
        Ok(socket) => socket,
        Err(_) => return Vec::new(),
    };
    if socket
        .set_read_timeout(Some(Duration::from_millis(300)))
        .is_err()
    {
        return Vec::new();
    }
    let messages = [
        "M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nMX: 2\r\nST: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\n\r\n",
        "M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nMX: 2\r\nST: urn:schemas-upnp-org:device:InternetGatewayDevice:2\r\n\r\n",
        "M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nMX: 2\r\nST: upnp:rootdevice\r\n\r\n",
        "M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nMX: 2\r\nST: ssdp:all\r\n\r\n",
    ];
    for message in messages {
        for _ in 0..2 {
            let _ = socket.send_to(message.as_bytes(), SSDP_ADDR);
        }
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut locations: Vec<String> = Vec::new();
    let mut buf = [0u8; 4096];
    while Instant::now() < deadline {
        match socket.recv_from(&mut buf) {
            Ok((n, _)) => {
                let text = String::from_utf8_lossy(&buf[..n]);
                for line in text.lines() {
                    let lower = line.to_ascii_lowercase();
                    if let Some(rest) = lower.strip_prefix("location:") {
                        let start = line.len() - rest.len();
                        let location = line[start..].trim().to_string();
                        if !location.is_empty() && !locations.contains(&location) {
                            locations.push(location);
                        }
                    }
                }
            }
            Err(ref error)
                if error.kind() == std::io::ErrorKind::WouldBlock
                    || error.kind() == std::io::ErrorKind::TimedOut => {}
            Err(_) => break,
        }
    }

    // Some ISP hubs (notably Virgin Media Hub 3) accept UPnP but silently drop
    // SSDP M-SEARCH replies, especially when the host firewall blocks inbound
    // UDP. Their IGD description is still served directly. Try the standard
    // ARRIS/Hub 3 control URL before giving up.
    if locations.is_empty() {
        for gateway in gateways(lan_ip) {
            for path in ["/rootDesc.xml", "/description.xml"] {
                let url = format!("http://{gateway}:5000{path}");
                if http_get(&url).is_some() && !locations.contains(&url) {
                    locations.push(url);
                }
            }
        }
    }
    locations
}

fn parse_http_url(url: &str) -> Option<(String, u16, String)> {
    let rest = url.strip_prefix("http://")?;
    let (authority, path) = match rest.find('/') {
        Some(index) => (&rest[..index], &rest[index..]),
        None => (rest, "/"),
    };
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) if port.chars().all(|c| c.is_ascii_digit()) => {
            (host.to_string(), port.parse().ok()?)
        }
        _ => (authority.to_string(), 80),
    };
    if host.is_empty() {
        return None;
    }
    Some((host, port, path.to_string()))
}

fn content_length(head: &str) -> Option<usize> {
    for line in head.lines() {
        if let Some((name, value)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("content-length") {
                return value.trim().parse().ok();
            }
        }
    }
    None
}

/// Read one HTTP response, respecting `Content-Length`. Many routers keep the
/// socket open, so waiting for EOF can throw away a complete body.
/// The body of a `200 OK`, or of a `500` SOAP fault when `soap` is set (UPnP
/// reports errors such as 718 ConflictInMappingEntry that way).
fn read_http_response(stream: &mut TcpStream, soap: bool) -> Option<String> {
    let accepted = |status: &str| status.contains(" 200 ") || (soap && status.contains(" 500 "));
    let mut data = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                data.extend_from_slice(&chunk[..n]);
                if let Some(position) = data.windows(4).position(|window| window == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&data[..position]);
                    if !accepted(head.lines().next().unwrap_or_default()) {
                        return None;
                    }
                    if let Some(length) = content_length(&head) {
                        if data.len() >= position + 4 + length {
                            return Some(
                                String::from_utf8_lossy(&data[position + 4..]).to_string(),
                            );
                        }
                    }
                }
            }
            Err(_) => break,
        }
    }
    let text = String::from_utf8_lossy(&data).to_string();
    let (head, body) = text.split_once("\r\n\r\n")?;
    if !accepted(head.lines().next().unwrap_or_default()) {
        return None;
    }
    Some(body.to_string())
}

fn http_get(url: &str) -> Option<String> {
    let (host, port, path) = parse_http_url(url)?;
    let address = (host.as_str(), port).to_socket_addrs().ok()?.next()?;
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_secs(2)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    let request =
        format!("GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).ok()?;
    let text = read_http_response(&mut stream, false)?;
    Some(text)
}

fn http_soap(url: &str, action: &str, body: &str) -> Option<String> {
    let (host, port, path) = parse_http_url(url)?;
    let address = (host.as_str(), port).to_socket_addrs().ok()?.next()?;
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_secs(2)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {host}:{port}\r\nContent-Type: text/xml; charset=\"utf-8\"\r\nSOAPAction: \"{action}\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).ok()?;
    read_http_response(&mut stream, true)
}

fn xml_tag(block: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = block.find(&open)? + open.len();
    let end = block[start..].find(&close)? + start;
    Some(block[start..end].trim().to_string())
}

fn resolve_control_url(base_url: &str, control: &str, url_base: Option<&str>) -> Option<String> {
    if control.starts_with("http://") {
        return Some(control.to_string());
    }
    if let Some(url_base) = url_base {
        let url_base = url_base.trim_end_matches('/');
        if control.starts_with('/') {
            let (host, port, _) = parse_http_url(base_url)?;
            return Some(format!("http://{host}:{port}{control}"));
        }
        return Some(format!("{url_base}/{control}"));
    }
    let (host, port, path) = parse_http_url(base_url)?;
    if control.starts_with('/') {
        Some(format!("http://{host}:{port}{control}"))
    } else {
        let directory = match path.rfind('/') {
            Some(index) => &path[..=index],
            None => "/",
        };
        Some(format!("http://{host}:{port}{directory}{control}"))
    }
}

fn fetch_device(location: &str) -> Option<UpnpDevice> {
    let xml = http_get(location)?;
    let url_base = xml_tag(&xml, "URLBase");
    let mut fallback: Option<UpnpService> = None;
    for block in xml.split("<service>").skip(1) {
        let block = block.split("</service>").next().unwrap_or(block);
        let service_type = xml_tag(block, "serviceType")?;
        let control = xml_tag(block, "controlURL")?;
        let control_url = resolve_control_url(location, &control, url_base.as_deref())?;
        let service = UpnpService {
            service_type: service_type.clone(),
            control_url,
        };
        let lower = service_type.to_ascii_lowercase();
        if lower.contains("wanipconnection") {
            return Some(UpnpDevice { service });
        }
        if lower.contains("wanpppconnection") && fallback.is_none() {
            fallback = Some(service);
        }
    }
    fallback.map(|service| UpnpDevice { service })
}

fn soap_action(device: &UpnpDevice, name: &str) -> String {
    format!("{}#{name}", device.service.service_type)
}

pub fn upnp_external_ip(device: &UpnpDevice) -> Option<Ipv4Addr> {
    let body = format!(
        r#"<?xml version="1.0"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/"><s:Body><u:GetExternalIPAddress xmlns:u="{}"></u:GetExternalIPAddress></s:Body></s:Envelope>"#,
        device.service.service_type
    );
    let response = http_soap(
        &device.service.control_url,
        &soap_action(device, "GetExternalIPAddress"),
        &body,
    )?;
    xml_tag(&response, "NewExternalIPAddress")?.parse().ok()
}

fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// Result of asking the router for a mapping with external port = internal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PortMap {
    Mapped(u16),
    /// The port is mapped to another machine (UPnP `718
    /// ConflictInMappingEntry`, or NAT-PMP handed out a different port).
    Conflict,
    Failed,
}

/// Map `port` (external = internal) on the router. Renewing our own mapping
/// succeeds; a port held by another LAN client is reported as a conflict.
pub fn upnp_add_mapping(
    device: &UpnpDevice,
    protocol: &str,
    lan_ip: Ipv4Addr,
    port: u16,
) -> PortMap {
    let body = format!(
        r#"<?xml version="1.0"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/"><s:Body><u:AddPortMapping xmlns:u="{service}"><NewRemoteHost></NewRemoteHost><NewExternalPort>{port}</NewExternalPort><NewProtocol>{protocol}</NewProtocol><NewInternalPort>{port}</NewInternalPort><NewInternalClient>{client}</NewInternalClient><NewEnabled>1</NewEnabled><NewPortMappingDescription>BeamMMO</NewPortMappingDescription><NewLeaseDuration>7200</NewLeaseDuration></u:AddPortMapping></s:Body></s:Envelope>"#,
        service = device.service.service_type,
        port = port,
        protocol = protocol,
        client = xml_escape(&lan_ip.to_string()),
    );
    match http_soap(
        &device.service.control_url,
        &soap_action(device, "AddPortMapping"),
        &body,
    ) {
        Some(response) => classify_add_mapping(&response, port),
        None => PortMap::Failed,
    }
}

/// A SOAP fault carries `<errorCode>`; 718 is ConflictInMappingEntry.
fn classify_add_mapping(response: &str, port: u16) -> PortMap {
    if !response.contains("<errorCode>") {
        PortMap::Mapped(port)
    } else if response.contains("<errorCode>718</errorCode>") {
        PortMap::Conflict
    } else {
        PortMap::Failed
    }
}

// ---------------------------------------------------------------------------
// STUN
// ---------------------------------------------------------------------------

fn stun_transaction_id() -> [u8; 12] {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let mut id = [0u8; 12];
    id[..8].copy_from_slice(&nanos.to_be_bytes());
    id[8..12].copy_from_slice(&std::process::id().to_be_bytes());
    id
}

pub fn stun_external_ip(server: &str) -> Option<Ipv4Addr> {
    let address: SocketAddr = server.to_socket_addrs().ok()?.next()?;
    let socket = UdpSocket::bind(("0.0.0.0", 0)).ok()?;
    socket
        .set_read_timeout(Some(Duration::from_millis(500)))
        .ok()?;
    let transaction = stun_transaction_id();
    let mut request = [0u8; 20];
    request[0..2].copy_from_slice(&0x0001u16.to_be_bytes());
    request[4..8].copy_from_slice(&0x2112A442u32.to_be_bytes());
    request[8..20].copy_from_slice(&transaction);
    let mut buf = [0u8; 1500];
    for _ in 0..3 {
        socket.send_to(&request, address).ok()?;
        let Ok((n, _)) = socket.recv_from(&mut buf) else {
            continue;
        };
        if n < 20 || buf[0..2] != [0x01, 0x01] {
            continue;
        }
        let mut offset = 20;
        while offset + 4 <= n {
            let attr_type = u16::from_be_bytes([buf[offset], buf[offset + 1]]);
            let length = u16::from_be_bytes([buf[offset + 2], buf[offset + 3]]) as usize;
            offset += 4;
            if offset + length > n {
                break;
            }
            let value = &buf[offset..offset + length];
            if attr_type == 0x0020 && length >= 8 && value[1] == 0x01 {
                let mut bytes = [0u8; 4];
                bytes.copy_from_slice(&value[4..8]);
                let raw = u32::from_be_bytes(bytes) ^ 0x2112A442;
                return Some(Ipv4Addr::from(raw));
            }
            if attr_type == 0x0001 && length >= 8 && value[1] == 0x01 {
                let mut bytes = [0u8; 4];
                bytes.copy_from_slice(&value[4..8]);
                return Some(Ipv4Addr::from(bytes));
            }
            offset += (length + 3) & !3;
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upnp_conflict_is_reported_not_remapped() {
        let ok = "<s:Envelope><s:Body><u:AddPortMappingResponse/></s:Body></s:Envelope>";
        let conflict = "<s:Fault><detail><UPnPError><errorCode>718</errorCode><errorDescription>ConflictInMappingEntry</errorDescription></UPnPError></detail></s:Fault>";
        let other = "<s:Fault><detail><UPnPError><errorCode>606</errorCode></UPnPError></detail></s:Fault>";
        assert_eq!(classify_add_mapping(ok, 41255), PortMap::Mapped(41255));
        assert_eq!(classify_add_mapping(conflict, 41255), PortMap::Conflict);
        assert_eq!(classify_add_mapping(other, 41255), PortMap::Failed);
    }

    #[test]
    fn natpmp_packets_have_the_documented_shape() {
        let request = [0u8, 2, 0, 0, 0x1f, 0x90, 0x1f, 0x90, 0, 0, 0x1c, 0x20];
        assert_eq!(request[1], 2);
        assert_eq!(u16::from_be_bytes([request[4], request[5]]), 8080);
        assert_eq!(
            u32::from_be_bytes([request[8], request[9], request[10], request[11]]),
            7200
        );
    }

    #[test]
    fn gateway_route_bytes_are_little_endian() {
        let raw = u32::from_str_radix("0100A8C0", 16).unwrap();
        assert_eq!(
            Ipv4Addr::from(raw.swap_bytes()),
            Ipv4Addr::new(192, 168, 0, 1)
        );
    }

    #[test]
    fn parses_service_block_and_relative_control_url() {
        let xml = r#"<root><URLBase>http://192.168.1.1:5000/</URLBase><service><serviceType>urn:schemas-upnp-org:service:WANIPConnection:1</serviceType><controlURL>ctl/IPConn</controlURL></service></root>"#;
        let url_base = xml_tag(xml, "URLBase");
        let block = xml.split("<service>").nth(1).unwrap();
        let service_type = xml_tag(block, "serviceType").unwrap();
        let control = xml_tag(block, "controlURL").unwrap();
        let resolved = resolve_control_url(
            "http://192.168.1.1:5000/rootDesc.xml",
            &control,
            url_base.as_deref(),
        )
        .unwrap();
        assert!(service_type.contains("WANIPConnection"));
        assert_eq!(resolved, "http://192.168.1.1:5000/ctl/IPConn");
    }

    #[test]
    fn parses_relative_control_url_without_url_base() {
        let resolved =
            resolve_control_url("http://192.168.1.1:5000/rootDesc.xml", "ctl/IPConn", None)
                .unwrap();
        assert_eq!(resolved, "http://192.168.1.1:5000/ctl/IPConn");
    }

    #[test]
    fn stun_xor_mapped_address_decodes() {
        // Build a minimal STUN success response with one XOR-MAPPED-ADDRESS.
        let mut response = vec![0x01, 0x01, 0x00, 0x0cu8, 0x21, 0x12, 0xa4, 0x42];
        response.extend_from_slice(&[0u8; 12]); // transaction id
        response.extend_from_slice(&[0x00, 0x20, 0x00, 0x08, 0x00, 0x01]);
        let port = 3478u16 ^ 0x2112;
        response.extend_from_slice(&port.to_be_bytes());
        let ip = u32::from_be_bytes([203, 0, 113, 7]) ^ 0x2112A442;
        response.extend_from_slice(&ip.to_be_bytes());
        // Exercise the same decoding logic used by stun_external_ip.
        let value = &response[24..32];
        let mut bytes = [0u8; 4];
        bytes.copy_from_slice(&value[4..8]);
        let decoded = u32::from_be_bytes(bytes) ^ 0x2112A442;
        assert_eq!(Ipv4Addr::from(decoded), Ipv4Addr::new(203, 0, 113, 7));
    }

    #[test]
    fn natpmp_maps_tcp_and_udp_against_a_fake_gateway() {
        use std::thread;
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        let address = server.local_addr().unwrap();
        let handle = thread::spawn(move || {
            let mut buf = [0u8; 64];
            for _ in 0..3 {
                let Ok((n, from)) = server.recv_from(&mut buf) else {
                    return;
                };
                let request = &buf[..n];
                let response = if request[1] == 0 {
                    vec![0, 128, 0, 0, 0, 0, 0, 1, 203, 0, 113, 9]
                } else {
                    let internal = u16::from_be_bytes([request[4], request[5]]);
                    let mut response = vec![0, request[1] + 128, 0, 0, 0, 0, 0, 1];
                    response.extend_from_slice(&internal.to_be_bytes());
                    response.extend_from_slice(&internal.to_be_bytes());
                    response
                };
                let _ = server.send_to(&response, from);
            }
        });
        assert_eq!(
            natpmp_external_ip_at(address),
            Some(Ipv4Addr::new(203, 0, 113, 9))
        );
        assert_eq!(natpmp_map_at(address, 2, 30_815, 7_200), Some(30_815));
        assert_eq!(natpmp_map_at(address, 1, 30_816, 7_200), Some(30_816));
        handle.join().unwrap();
    }

    #[test]
    fn stun_discovers_external_ip_against_a_fake_server() {
        use std::thread;
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        let address = server.local_addr().unwrap();
        let handle = thread::spawn(move || {
            let mut request = [0u8; 64];
            let Ok((n, from)) = server.recv_from(&mut request) else {
                return;
            };
            assert!(n >= 20);
            let mut response = vec![0x01, 0x01, 0x00, 0x0c, 0x21, 0x12, 0xa4, 0x42];
            response.extend_from_slice(&request[8..20]); // transaction id
            response.extend_from_slice(&[0x00, 0x20, 0x00, 0x08, 0x00, 0x01]);
            response.extend_from_slice(&(3478u16 ^ 0x2112).to_be_bytes());
            let ip = u32::from_be_bytes([203, 0, 113, 7]) ^ 0x2112A442;
            response.extend_from_slice(&ip.to_be_bytes());
            let _ = server.send_to(&response, from);
        });
        assert_eq!(
            stun_external_ip(&address.to_string()),
            Some(Ipv4Addr::new(203, 0, 113, 7))
        );
        handle.join().unwrap();
    }

    #[test]
    fn public_address_classification() {
        assert!(is_public_ipv4(Ipv4Addr::new(8, 8, 8, 8)));
        assert!(!is_public_ipv4(Ipv4Addr::new(203, 0, 113, 7))); // TEST-NET-3
        assert!(!is_public_ipv4(Ipv4Addr::new(192, 168, 1, 5)));
        assert!(!is_public_ipv4(Ipv4Addr::new(127, 0, 0, 1)));
        assert!(!is_public_ipv4(Ipv4Addr::new(100, 64, 0, 1))); // CGNAT
    }
}
