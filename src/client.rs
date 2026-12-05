use crate::{
    lease::{LeaseAction, LeaseStatus},
    lease_client::{reconcile_claim, LeaseClient, LocalState},
    node::Msg,
    offline::{OfflineOp, OfflineQueue},
    p2p::{
        forward_targets, PeerMessage, PeerPayload, SeenCache, DEFAULT_FANOUT, DEFAULT_SEEN_CAP,
        DEFAULT_TTL_HOPS,
    },
    types::{
        Capability, DiscoveryFilter, IncidentCategory, IncidentRequest, IncidentStatus,
        PresenceRecord, PresenceRole, PresenceStatus, ResponsePlan, ZoneId,
    },
};
use std::{
    collections::HashMap,
    env,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    net::UdpSocket,
    sync::{mpsc, Mutex as AsyncMutex, Semaphore},
    task::JoinSet,
    time::sleep,
};

#[derive(Clone, Debug)]
pub struct ClientConfig {
    pub node_addresses: Vec<SocketAddr>,
    pub client_id: String,
    pub simulated_users: usize,
    pub requests_per_user: usize,
    pub max_in_flight: usize,
    pub request_timeout: Duration,
    pub request_interval: Duration,
}

impl ClientConfig {
    pub fn from_env() -> Result<Self, String> {
        let node_addresses = parse_node_addresses(
            &env::var("RM_NODES")
                .unwrap_or_else(|_| "1@127.0.0.1:7001,2@127.0.0.1:7002,3@127.0.0.1:7003".into()),
        )?
        .into_iter()
        .map(|(_, address)| address)
        .collect();
        let client_id = env::var("RM_CLIENT_ID").unwrap_or_else(|_| {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            format!("client-{}-{now}", std::process::id())
        });
        Ok(Self {
            node_addresses,
            client_id,
            simulated_users: env_usize("RM_CLIENT_USERS", 10)?,
            requests_per_user: env_usize("RM_CLIENT_REQUESTS_PER_USER", 10)?,
            max_in_flight: env_usize("RM_CLIENT_MAX_IN_FLIGHT", 32)?,
            request_timeout: Duration::from_millis(env_u64("RM_CLIENT_TIMEOUT_MS", 5000)?),
            request_interval: Duration::from_millis(env_u64("RM_CLIENT_RATE_MS", 0)?),
        })
    }

    fn validate(&self) -> Result<(), String> {
        if self.node_addresses.is_empty() {
            return Err("at least one node address is required".into());
        }
        if self.simulated_users == 0 || self.max_in_flight == 0 {
            return Err(
                "RM_CLIENT_USERS and RM_CLIENT_MAX_IN_FLIGHT must be greater than zero".into(),
            );
        }
        if self.request_timeout.is_zero() {
            return Err("RM_CLIENT_TIMEOUT_MS must be greater than zero".into());
        }
        Ok(())
    }
}

fn env_usize(key: &str, default: usize) -> Result<usize, String> {
    env::var(key).map_or(Ok(default), |value| {
        value
            .parse()
            .map_err(|error| format!("{key} must be a non-negative integer: {error}"))
    })
}

fn env_u64(key: &str, default: u64) -> Result<u64, String> {
    env::var(key).map_or(Ok(default), |value| {
        value
            .parse()
            .map_err(|error| format!("{key} must be a non-negative integer: {error}"))
    })
}

pub fn parse_node_addresses(value: &str) -> Result<Vec<(u32, SocketAddr)>, String> {
    value
        .split(',')
        .map(|entry| {
            let (id, address) = entry.split_once('@').ok_or_else(|| {
                format!("invalid node entry '{entry}'; expected NODE_ID@HOST:PORT")
            })?;
            Ok((
                id.parse()
                    .map_err(|error| format!("invalid node ID '{id}': {error}"))?,
                address
                    .parse()
                    .map_err(|error| format!("invalid socket address '{address}': {error}"))?,
            ))
        })
        .collect()
}

#[derive(Debug)]
struct RequestMeasurement {
    succeeded: bool,
    timed_out: bool,
    processed_by_node: Option<u32>,
    pub latency: Duration,
    pub queue_wait: Duration,
}

#[derive(Debug)]
pub struct WorkloadReport {
    pub submitted: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub timed_out: usize,
    pub mean_latency_ms: f64,
    pub median_latency_ms: f64,
    pub p95_latency_ms: f64,
    pub p99_latency_ms: f64,
    pub throughput_rps: f64,
    pub mean_client_queue_wait_ms: f64,
    pub max_concurrent_requests: usize,
    pub per_node_requests: HashMap<u32, usize>,
}

pub async fn run_workload(config: ClientConfig) -> Result<WorkloadReport, String> {
    config.validate()?;
    let semaphore = Arc::new(Semaphore::new(config.max_in_flight));
    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));
    let started = Instant::now();
    let mut users = JoinSet::new();
    let user_workers = config.simulated_users.min(config.max_in_flight);
    let (user_tx, user_rx) = mpsc::channel(user_workers);
    let user_rx = Arc::new(AsyncMutex::new(user_rx));

    for _ in 0..user_workers {
        let config = config.clone();
        let semaphore = Arc::clone(&semaphore);
        let active = Arc::clone(&active);
        let max_active = Arc::clone(&max_active);
        let user_rx = Arc::clone(&user_rx);
        users.spawn(async move {
            let mut measurements = Vec::new();
            loop {
                let user = user_rx.lock().await.recv().await;
                let Some(user) = user else {
                    break;
                };
                measurements.extend(
                    run_user(
                        &config,
                        user,
                        Arc::clone(&semaphore),
                        Arc::clone(&active),
                        Arc::clone(&max_active),
                    )
                    .await,
                );
            }
            measurements
        });
    }
    for user in 0..config.simulated_users {
        user_tx
            .send(user)
            .await
            .map_err(|error| format!("simulated-user queue stopped: {error}"))?;
    }
    drop(user_tx);

    let mut measurements = Vec::new();
    while let Some(result) = users.join_next().await {
        match result {
            Ok(user_measurements) => measurements.extend(user_measurements),
            Err(error) => return Err(format!("simulated-user task failed: {error}")),
        }
    }

    async fn run_user(
        config: &ClientConfig,
        user: usize,
        semaphore: Arc<Semaphore>,
        active: Arc<AtomicUsize>,
        max_active: Arc<AtomicUsize>,
    ) -> Vec<RequestMeasurement> {
        let user_id = format!("{}-user-{user}", config.client_id);
        let mut measurements = Vec::new();
        for sequence in 0..config.requests_per_user {
            let queued_at = Instant::now();
            let permit = match semaphore.clone().acquire_owned().await {
                Ok(permit) => permit,
                Err(_error) => {
                    measurements.push(RequestMeasurement {
                        succeeded: false,
                        timed_out: false,
                        processed_by_node: None,
                        latency: queued_at.elapsed(),
                        queue_wait: queued_at.elapsed(),
                    });
                    continue;
                }
            };
            let queue_wait = queued_at.elapsed();
            let current = active.fetch_add(1, Ordering::Relaxed) + 1;
            max_active.fetch_max(current, Ordering::Relaxed);
            let request_id = format!("{}-{sequence}", user_id);
            let req = make_request(request_id, user_id.clone(), sequence as u32);
            let request_id = req.request_id.clone();
            let request_started = Instant::now();
            let result = submit_request(config, req).await;
            if let Err(error) = &result {
                eprintln!("CLIENT_ERROR,user_id={user_id},request_id={request_id},error={error}");
            }
            let timed_out = result
                .as_ref()
                .err()
                .is_some_and(|error| error == "request timed out");
            measurements.push(RequestMeasurement {
                succeeded: result.is_ok(),
                timed_out,
                processed_by_node: result.ok().map(|plan| plan.processed_by_node),
                latency: request_started.elapsed(),
                queue_wait,
            });
            active.fetch_sub(1, Ordering::Relaxed);
            drop(permit);
            if !config.request_interval.is_zero() {
                sleep(config.request_interval).await;
            }
        }
        measurements
    }

    Ok(summarize(
        measurements,
        started.elapsed(),
        max_active.load(Ordering::Relaxed),
    ))
}

fn make_request(request_id: String, reporter_id: String, sequence: u32) -> IncidentRequest {
    IncidentRequest {
        request_id,
        incident_id: format!("incident-{reporter_id}-{sequence}"),
        reporter_id,
        category: IncidentCategory::BlockedRoad,
        location_zone: sequence % 20,
        severity: (sequence % 5 + 1) as u8,
        timestamp_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64,
        status: IncidentStatus::Open,
        ttl_secs: 300,
    }
}

pub static RETRIED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static RETRIED_OK: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static RESEND_ROUNDS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

async fn submit_request(
    config: &ClientConfig,
    req: IncidentRequest,
) -> Result<ResponsePlan, String> {
    let bind_addr = match config.node_addresses[0].ip() {
        IpAddr::V4(_) => SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
        IpAddr::V6(_) => SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0),
    };
    let socket = UdpSocket::bind(bind_addr)
        .await
        .map_err(|error| format!("bind client socket: {error}"))?;
    let local_port = socket
        .local_addr()
        .map_err(|error| format!("read client socket address: {error}"))?
        .port();
    let mut packets = Vec::with_capacity(config.node_addresses.len());
    for &address in &config.node_addresses {
        let client_ip = std::net::UdpSocket::bind(bind_addr)
            .and_then(|s| {
                s.connect(address)?;
                Ok(s.local_addr()?.ip())
            })
            .unwrap_or_else(|_| bind_addr.ip());
        let reply_to = SocketAddr::new(client_ip, local_port);
        let bytes = serde_json::to_vec(&Msg::Request {
            req: req.clone(),
            reply_to,
        })
        .map_err(|error| format!("serialize request: {error}"))?;
        packets.push((address, bytes));
    }
    for (address, bytes) in &packets {
        let _ = socket.send_to(bytes, address).await;
    }

    const MAX_RESENDS: usize = 4;
    const RESEND_INTERVAL: Duration = Duration::from_millis(1000);
    let deadline = Instant::now() + config.request_timeout;
    let mut resends = 0usize;
    let mut busy_nodes = 0;
    let mut buf = vec![0u8; 16384];
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("request timed out".into());
        }
        let wait_slice = if resends < MAX_RESENDS {
            remaining.min(RESEND_INTERVAL)
        } else {
            remaining
        };
        let (size, source) = match tokio::time::timeout(wait_slice, socket.recv_from(&mut buf)).await
        {
            Ok(Ok(response)) => response,
            Ok(Err(error)) if error.kind() == std::io::ErrorKind::ConnectionRefused => continue,
            Ok(Err(error)) => return Err(format!("receive response: {error}")),
            Err(_) => {
                if Instant::now() < deadline && resends < MAX_RESENDS {
                    resends += 1;
                    RESEND_ROUNDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if resends == 1 {
                        RETRIED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    busy_nodes = 0;
                    for (address, bytes) in &packets {
                        let _ = socket.send_to(bytes, address).await;
                    }
                    continue;
                }
                return Err("request timed out".into());
            }
        };
        let message = match serde_json::from_slice::<Msg>(&buf[..size]) {
            Ok(message) => message,
            Err(error) => {
                eprintln!("ignored malformed cloud response: {error}");
                continue;
            }
        };
        match message {
            Msg::Reply { plan, .. } if plan.request_id == req.request_id => {
                let ack = serde_json::to_vec(&Msg::Ack {
                    request_id: req.request_id.clone(),
                })
                .map_err(|error| format!("serialize acknowledgment: {error}"))?;
                socket
                    .send_to(&ack, source)
                    .await
                    .map_err(|error| format!("send acknowledgment: {error}"))?;
                if resends > 0 {
                    RETRIED_OK.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                return Ok(plan);
            }
            Msg::Busy { request_id, .. } if request_id == req.request_id => {
                busy_nodes += 1;
                if busy_nodes >= config.node_addresses.len() {
                    return Err(
                        "all cloud nodes rejected the request because their queues are full".into(),
                    );
                }
            }
            _ => {}
        }
    }
}

fn summarize(
    measurements: Vec<RequestMeasurement>,
    elapsed: Duration,
    max_concurrent_requests: usize,
) -> WorkloadReport {
    let submitted = measurements.len();
    let succeeded = measurements.iter().filter(|m| m.succeeded).count();
    let timed_out = measurements.iter().filter(|m| m.timed_out).count();
    let mut latencies: Vec<f64> = measurements
        .iter()
        .map(|m| m.latency.as_secs_f64() * 1000.0)
        .collect();
    let mean_latency_ms = mean(&latencies);
    latencies.sort_by(f64::total_cmp);
    let percentile = |p: f64| {
        if latencies.is_empty() {
            0.0
        } else {
            latencies[((latencies.len() as f64 * p).ceil() as usize)
                .saturating_sub(1)
                .min(latencies.len() - 1)]
        }
    };
    let mean_client_queue_wait_ms = mean(
        &measurements
            .iter()
            .map(|m| m.queue_wait.as_secs_f64() * 1000.0)
            .collect::<Vec<_>>(),
    );
    let per_node_requests = measurements
        .iter()
        .filter_map(|m| m.processed_by_node)
        .fold(HashMap::new(), |mut counts, plan| {
            *counts.entry(plan).or_insert(0) += 1;
            counts
        });
    WorkloadReport {
        submitted,
        succeeded,
        failed: submitted - succeeded,
        timed_out,
        mean_latency_ms,
        median_latency_ms: percentile(0.50),
        p95_latency_ms: percentile(0.95),
        p99_latency_ms: percentile(0.99),
        throughput_rps: if elapsed.is_zero() {
            0.0
        } else {
            succeeded as f64 / elapsed.as_secs_f64()
        },
        mean_client_queue_wait_ms,
        max_concurrent_requests,
        per_node_requests,
    }
}

fn mean(values: &[f64]) -> f64 {
    if values.is_empty() {
        0.0
    } else {
        values.iter().sum::<f64>() / values.len() as f64
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Bind a long-lived client UDP socket (required so presence can advertise a P2P endpoint).
pub async fn bind_client_socket() -> Result<UdpSocket, String> {
    let host = env::var("RM_CLIENT_BIND").unwrap_or_else(|_| "0.0.0.0".into());
    UdpSocket::bind(format!("{host}:0"))
        .await
        .map_err(|e| format!("bind client socket: {e}"))
}

/// Endpoint string advertised in presence. Defaults to 127.0.0.1:<port> so local/Docker
/// demos can dial the socket; override host with `RM_ADVERTISE_HOST`.
pub fn advertise_endpoint(sock: &UdpSocket) -> Result<String, String> {
    let local = sock.local_addr().map_err(|e| e.to_string())?;
    let host = env::var("RM_ADVERTISE_HOST").unwrap_or_else(|_| "127.0.0.1".into());
    Ok(format!("{host}:{}", local.port()))
}

async fn recv_peer_msg(sock: &UdpSocket, timeout: Duration) -> Option<PeerMessage> {
    let deadline = Instant::now() + timeout;
    let mut buf = vec![0u8; 65535];
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return None;
        }
        let Ok(Ok((n, _))) = tokio::time::timeout(rem, sock.recv_from(&mut buf)).await else {
            return None;
        };
        if let Ok(Msg::Peer { msg }) = serde_json::from_slice::<Msg>(&buf[..n]) {
            return Some(msg);
        }
    }
}

pub async fn send_peer(sock: &UdpSocket, to: SocketAddr, msg: &PeerMessage) -> Result<(), String> {
    let wire = Msg::Peer { msg: msg.clone() };
    let bytes = serde_json::to_vec(&wire).map_err(|e| e.to_string())?;
    sock.send_to(&bytes, to)
        .await
        .map_err(|e| format!("p2p send: {e}"))?;
    Ok(())
}

pub async fn register_presence(
    sock: &UdpSocket,
    nodes: &[SocketAddr],
    record: &PresenceRecord,
    timeout: Duration,
) -> Result<PresenceStatus, String> {
    let reply_to = sock
        .local_addr()
        .map_err(|e| format!("local_addr: {e}"))?;
    let msg = Msg::PresenceRegister {
        record: record.clone(),
        reply_to,
    };
    let bytes = serde_json::to_vec(&msg).map_err(|e| e.to_string())?;
    for addr in nodes {
        let _ = sock.send_to(&bytes, addr).await;
    }
    wait_presence_ack(sock, &record.user_id, &record.op_id, timeout).await
}

pub async fn renew_presence(
    sock: &UdpSocket,
    nodes: &[SocketAddr],
    user_id: &str,
    version: u64,
    lease_until_ms: u64,
    op_id: &str,
    timeout: Duration,
) -> Result<PresenceStatus, String> {
    let reply_to = sock
        .local_addr()
        .map_err(|e| format!("local_addr: {e}"))?;
    let msg = Msg::PresenceRenew {
        user_id: user_id.to_string(),
        version,
        lease_until_ms,
        op_id: op_id.to_string(),
        reply_to,
    };
    let bytes = serde_json::to_vec(&msg).map_err(|e| e.to_string())?;
    for addr in nodes {
        let _ = sock.send_to(&bytes, addr).await;
    }
    wait_presence_ack(sock, user_id, op_id, timeout).await
}

pub async fn discovery_query(
    sock: &UdpSocket,
    nodes: &[SocketAddr],
    filter: DiscoveryFilter,
    timeout: Duration,
) -> Result<Vec<PresenceRecord>, String> {
    let reply_to = sock
        .local_addr()
        .map_err(|e| format!("local_addr: {e}"))?;
    let msg = Msg::DiscoveryQuery { filter, reply_to };
    let bytes = serde_json::to_vec(&msg).map_err(|e| e.to_string())?;
    for addr in nodes {
        let _ = sock.send_to(&bytes, addr).await;
    }
    let deadline = Instant::now() + timeout;
    let mut buf = vec![0u8; 65535];
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("discovery query timed out".into());
        }
        let Ok(Ok((n, _))) = tokio::time::timeout(remaining, sock.recv_from(&mut buf)).await else {
            return Err("discovery query timed out".into());
        };
        match serde_json::from_slice::<Msg>(&buf[..n]) {
            Ok(Msg::DiscoveryResult { peers }) => return Ok(peers),
            Ok(Msg::PresenceAck { .. }) => continue, // ignore late acks
            _ => continue,
        }
    }
}

async fn wait_presence_ack(
    sock: &UdpSocket,
    user_id: &str,
    op_id: &str,
    timeout: Duration,
) -> Result<PresenceStatus, String> {
    let deadline = Instant::now() + timeout;
    let mut buf = vec![0u8; 65535];
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(format!("presence ack timed out for {user_id}/{op_id}"));
        }
        let Ok(Ok((n, _))) = tokio::time::timeout(remaining, sock.recv_from(&mut buf)).await else {
            return Err(format!("presence ack timed out for {user_id}/{op_id}"));
        };
        if let Ok(Msg::PresenceAck {
            user_id: uid,
            op_id: oid,
            status,
            ..
        }) = serde_json::from_slice::<Msg>(&buf[..n])
        {
            if uid == user_id && oid == op_id {
                return Ok(status);
            }
        }
    }
}

/// Demo helper: register N synthetic users, query by zone and capability, print results.
pub async fn run_discovery_demo() -> Result<(), String> {
    let nodes = parse_node_addresses(
        &env::var("RM_NODES")
            .unwrap_or_else(|_| "1@127.0.0.1:7001,2@127.0.0.1:7002,3@127.0.0.1:7003".into()),
    )?
    .into_iter()
    .map(|(_, a)| a)
    .collect::<Vec<_>>();
    let n_users = env_usize("RM_DISCOVERY_USERS", 12)?;
    let lease_ms = env_u64("RM_PRESENCE_LEASE_MS", 15_000)?;
    let timeout = Duration::from_millis(env_u64("RM_CLIENT_TIMEOUT_MS", 5000)?);
    let sock = bind_client_socket().await?;
    let endpoint = advertise_endpoint(&sock)?;
    let base = now_ms();
    for i in 0..n_users {
        let zone = (i % 4) as u32;
        let cap = if i % 2 == 0 {
            Capability::Medical
        } else {
            Capability::Network
        };
        let record = PresenceRecord {
            user_id: format!("user-{i}"),
            role: if i % 3 == 0 {
                PresenceRole::VolunteerResponder
            } else {
                PresenceRole::CampusClient
            },
            zone,
            capabilities: vec![cap],
            resources: vec![],
            endpoint: endpoint.clone(),
            lease_until_ms: base + lease_ms,
            version: 1,
            op_id: format!("reg-{i}-{base}"),
        };
        let status = register_presence(&sock, &nodes, &record, timeout).await?;
        println!("DISCOVERY_DEMO,REGISTER,{},{:?}", record.user_id, status);
    }
    let by_zone = discovery_query(&sock, &nodes, DiscoveryFilter::Zone(1), timeout).await?;
    println!(
        "DISCOVERY_DEMO,QUERY_ZONE,1,count={},ids={:?}",
        by_zone.len(),
        by_zone.iter().map(|p| &p.user_id).collect::<Vec<_>>()
    );
    let by_cap = discovery_query(
        &sock,
        &nodes,
        DiscoveryFilter::Capability(Capability::Medical),
        timeout,
    )
    .await?;
    println!(
        "DISCOVERY_DEMO,QUERY_CAP,Medical,count={},ids={:?}",
        by_cap.len(),
        by_cap.iter().map(|p| &p.user_id).collect::<Vec<_>>()
    );
    let all = discovery_query(&sock, &nodes, DiscoveryFilter::All, timeout).await?;
    println!("DISCOVERY_DEMO,QUERY_ALL,count={}", all.len());
    Ok(())
}

/// Two (or three) clients: register via cloud, then exchange PeerSummary/PeerAck directly.
/// Also exercises one hop-limited forward to a third peer in the same zone.
pub async fn run_p2p_demo() -> Result<(), String> {
    let nodes = parse_node_addresses(
        &env::var("RM_NODES")
            .unwrap_or_else(|_| "1@127.0.0.1:7001,2@127.0.0.1:7002,3@127.0.0.1:7003".into()),
    )?
    .into_iter()
    .map(|(_, a)| a)
    .collect::<Vec<_>>();
    let timeout = Duration::from_millis(env_u64("RM_CLIENT_TIMEOUT_MS", 5000)?);
    let lease_ms = env_u64("RM_PRESENCE_LEASE_MS", 30_000)?;
    let zone: ZoneId = 1;
    let base = now_ms();

    let alice_sock = Arc::new(bind_client_socket().await?);
    let bob_sock = Arc::new(bind_client_socket().await?);
    let carol_sock = Arc::new(bind_client_socket().await?);

    let mut regs = Vec::new();
    for (name, sock) in [
        ("alice", alice_sock.as_ref()),
        ("bob", bob_sock.as_ref()),
        ("carol", carol_sock.as_ref()),
    ] {
        let record = PresenceRecord {
            user_id: name.into(),
            role: PresenceRole::CampusClient,
            zone,
            capabilities: vec![Capability::Medical],
            resources: vec![],
            endpoint: advertise_endpoint(sock)?,
            lease_until_ms: base + lease_ms,
            version: 1,
            op_id: format!("reg-{name}-{base}"),
        };
        let st = register_presence(sock, &nodes, &record, timeout).await?;
        println!("P2P_DEMO,REGISTER,{name},{st:?}");
        regs.push(record);
    }

    let directory = discovery_query(alice_sock.as_ref(), &nodes, DiscoveryFilter::Zone(zone), timeout)
        .await?;
    let peer_table: Vec<(String, SocketAddr, ZoneId)> = directory
        .iter()
        .filter_map(|r| {
            let addr: SocketAddr = r.endpoint.parse().ok()?;
            Some((r.user_id.clone(), addr, r.zone))
        })
        .collect();
    let bob_addr = peer_table
        .iter()
        .find(|(u, _, _)| u == "bob")
        .map(|(_, a, _)| *a)
        .ok_or("bob missing from discovery")?;
    let carol_addr = peer_table
        .iter()
        .find(|(u, _, _)| u == "carol")
        .map(|(_, a, _)| *a)
        .ok_or("carol missing from discovery")?;

    // Bob + Carol receive loops (deliver + ack + optional forward).
    let bob_seen = Arc::new(SeenCache::new(DEFAULT_SEEN_CAP));
    let carol_seen = Arc::new(SeenCache::new(DEFAULT_SEEN_CAP));
    let peers_for_fwd = peer_table.clone();
    let bob_task = {
        let sock = Arc::clone(&bob_sock);
        let seen = Arc::clone(&bob_seen);
        let peers = peers_for_fwd.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 65535];
            let deadline = Instant::now() + timeout;
            while Instant::now() < deadline {
                let rem = deadline.saturating_duration_since(Instant::now());
                let Ok(Ok((n, from))) =
                    tokio::time::timeout(rem, sock.recv_from(&mut buf)).await
                else {
                    break;
                };
                let Ok(Msg::Peer { msg }) = serde_json::from_slice::<Msg>(&buf[..n]) else {
                    continue;
                };
                if !seen.insert_if_new(&msg.msg_id) {
                    println!("P2P_DUP,bob,{}", msg.msg_id);
                    continue;
                }
                match &msg.payload {
                    PeerPayload::Summary { incident_id, text } => {
                        println!(
                            "P2P_DELIVER,bob,from={},hop={},incident={},text={}",
                            msg.from_user, msg.hop, incident_id, text
                        );
                        let ack = msg.ack_for("bob");
                        let _ = send_peer(&sock, from, &ack).await;
                        if let Some(fwd) = msg.forwarded("bob") {
                            for dest in forward_targets(
                                &peers,
                                &fwd,
                                "bob",
                                Some(from),
                                DEFAULT_FANOUT,
                            ) {
                                if dest == from {
                                    continue;
                                }
                                let _ = send_peer(&sock, dest, &fwd).await;
                                println!("P2P_FWD,bob,to={},msg_id={}", dest, fwd.msg_id);
                            }
                        }
                    }
                    PeerPayload::Ack { ack_of } => {
                        println!("P2P_ACK,bob,ack_of={ack_of}");
                    }
                    _ => {}
                }
            }
        })
    };
    let carol_task = {
        let sock = Arc::clone(&carol_sock);
        let seen = Arc::clone(&carol_seen);
        tokio::spawn(async move {
            let mut buf = vec![0u8; 65535];
            let deadline = Instant::now() + timeout;
            while Instant::now() < deadline {
                let rem = deadline.saturating_duration_since(Instant::now());
                let Ok(Ok((n, _from))) =
                    tokio::time::timeout(rem, sock.recv_from(&mut buf)).await
                else {
                    break;
                };
                let Ok(Msg::Peer { msg }) = serde_json::from_slice::<Msg>(&buf[..n]) else {
                    continue;
                };
                if !seen.insert_if_new(&msg.msg_id) {
                    println!("P2P_DUP,carol,{}", msg.msg_id);
                    continue;
                }
                if let PeerPayload::Summary { incident_id, .. } = &msg.payload {
                    println!(
                        "P2P_DELIVER,carol,from={},hop={},incident={}",
                        msg.from_user, msg.hop, incident_id
                    );
                }
            }
        })
    };

    sleep(Duration::from_millis(100)).await;
    let summary = PeerMessage::new_summary(
        "alice",
        zone,
        "inc-p2p-1",
        "road blocked near zone 1",
        DEFAULT_TTL_HOPS,
    );
    let t0 = Instant::now();
    // Direct path: alice → bob (cloud not in the data path).
    send_peer(alice_sock.as_ref(), bob_addr, &summary).await?;
    println!(
        "P2P_PATH,direct,from=alice,to={},msg_id={}",
        bob_addr, summary.msg_id
    );

    // Wait for ack from bob.
    let mut buf = vec![0u8; 65535];
    let mut got_ack = false;
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let rem = deadline.saturating_duration_since(Instant::now());
        let Ok(Ok((n, _))) = tokio::time::timeout(rem, alice_sock.recv_from(&mut buf)).await else {
            break;
        };
        if let Ok(Msg::Peer { msg }) = serde_json::from_slice::<Msg>(&buf[..n]) {
            if let PeerPayload::Ack { ack_of } = &msg.payload {
                if ack_of == &summary.msg_id {
                    let ms = t0.elapsed().as_secs_f64() * 1000.0;
                    println!("P2P_LATENCY,msg_id={},rtt_ms={:.3}", summary.msg_id, ms);
                    println!("P2P_ACK,alice,from={},ack_of={ack_of}", msg.from_user);
                    got_ack = true;
                    break;
                }
            }
        }
    }
    if !got_ack {
        return Err("timed out waiting for PeerAck from bob".into());
    }

    // Duplicate suppression: resend same msg_id envelope to bob.
    send_peer(alice_sock.as_ref(), bob_addr, &summary).await?;
    sleep(Duration::from_millis(200)).await;

    // Intentionally do NOT send Peer* to cloud addresses — path stays direct.
    // (If someone misroutes, cloud logs P2P_LEAK.)
    let _ = carol_addr;
    let _ = regs;

    // Give carol a moment to receive the forward from bob.
    sleep(Duration::from_millis(300)).await;
    bob_task.abort();
    carol_task.abort();
    println!("P2P_DEMO,OK,direct_ack=1,cloud_relay=0");
    Ok(())
}

/// Required scenario "Conflicting claim": alice and bob claim the same resource at the same
/// instant through two different cloud nodes. The per-resource Paxos round lets exactly one win;
/// the other is told who holds it, and no node may show a different holder.
pub async fn run_conflict_demo() -> Result<(), String> {
    let nodes = cloud_nodes()?;
    let resource = format!("generator-{}", now_ms());
    let alice = Arc::new(LeaseClient::new("alice", nodes.clone()));
    let bob = Arc::new(LeaseClient::new("bob", nodes.clone()));
    let op_a = alice.op(LeaseAction::Claim, &resource, 60_000, 0);
    let op_b = bob.op(LeaseAction::Claim, &resource, 60_000, 0);
    let (a, b) = (Arc::clone(&alice), Arc::clone(&bob));
    let (ra, rb) = tokio::join!(
        tokio::spawn(async move { a.call_via(&op_a, 0).await }),
        tokio::spawn(async move { b.call_via(&op_b, 1).await }),
    );
    let (ra, rb) = (ra.map_err(|e| e.to_string())?, rb.map_err(|e| e.to_string())?);
    for (who, r) in [("alice", &ra), ("bob", &rb)] {
        println!("CONFLICT_DEMO,CLAIM,{who},{:?},via_node={},kind={}", r.status, r.node_id, r.kind);
    }
    let (winner, loser) = match (ra.status, rb.status) {
        (LeaseStatus::Confirmed, LeaseStatus::Rejected) => (&ra, &rb),
        (LeaseStatus::Rejected, LeaseStatus::Confirmed) => (&rb, &ra),
        _ => {
            return Err(format!(
                "expected exactly one winner, got alice={:?} bob={:?}",
                ra.status, rb.status
            ))
        }
    };
    if loser.kind != "held" {
        return Err(format!("loser should be told the resource is held, got {loser:?}"));
    }
    let holder = winner.lease.as_ref().ok_or("winner reply carries no lease")?.holder_id.clone();
    println!("CONFLICT_DEMO,DETECTED,resource={resource},holder={holder},loser_told=\"{}\"", loser.reason);
    sleep(Duration::from_millis(100)).await; // let the Commit reach every node
    for (node, lease) in alice.query_all(&resource).await {
        let seen = lease.map(|l| l.holder_id);
        println!("CONFLICT_DEMO,NODE_VIEW,node={node},holder={}", seen.as_deref().unwrap_or("none"));
        if seen.as_ref().is_some_and(|h| *h != holder) {
            return Err(format!("node {node} shows holder {seen:?}, expected {holder}"));
        }
    }
    println!("CONFLICT_DEMO,OK");
    Ok(())
}

/// Offline queue → reconnect renew → replay speculative claim + summary.
pub async fn run_offline_demo() -> Result<(), String> {
    let nodes = cloud_nodes()?;
    let timeout = Duration::from_millis(env_u64("RM_CLIENT_TIMEOUT_MS", 5000)?);
    let lease_ms = env_u64("RM_PRESENCE_LEASE_MS", 30_000)?;
    let sock = bind_client_socket().await?;
    let bob = Arc::new(bind_client_socket().await?);
    let base = now_ms();
    let alice_rec = PresenceRecord {
        user_id: "alice".into(),
        role: PresenceRole::CampusClient,
        zone: 1,
        capabilities: vec![Capability::Logistics],
        resources: vec![],
        endpoint: advertise_endpoint(&sock)?,
        lease_until_ms: base + lease_ms,
        version: 1,
        op_id: format!("reg-alice-off-{base}"),
    };
    let bob_rec = PresenceRecord {
        user_id: "bob".into(),
        role: PresenceRole::CampusClient,
        zone: 1,
        capabilities: vec![Capability::Logistics],
        resources: vec![],
        endpoint: advertise_endpoint(bob.as_ref())?,
        lease_until_ms: base + lease_ms,
        version: 1,
        op_id: format!("reg-bob-off-{base}"),
    };
    register_presence(&sock, &nodes, &alice_rec, timeout).await?;
    register_presence(bob.as_ref(), &nodes, &bob_rec, timeout).await?;

    // Simulate disconnect: only local queue, no cloud/P2P sends yet.
    let q = OfflineQueue::from_env();
    q.push_summary("inc-offline-1", "queued while disconnected", 1);
    // Same incident again while still offline: the newer text makes the older one obsolete.
    q.push_summary("inc-offline-1", "updated while still disconnected", 1);
    // Offline lease claims are only queued; the client treats them as Speculative.
    let alice_leases = LeaseClient::new("alice", nodes.clone());
    let bob_leases = LeaseClient::new("bob", nodes.clone());
    let pump = format!("pump-9-{base}");
    let valve = format!("valve-3-{base}");
    q.push_speculative_claim(alice_leases.op(LeaseAction::Claim, &pump, 60_000, 0));
    // A second offline claim, on a resource that bob will claim online meanwhile.
    q.push_speculative_claim(alice_leases.op(LeaseAction::Claim, &valve, 60_000, 0));
    println!("OFFLINE_DEMO,QUEUED,len={}", q.len());

    // Reconnect: renew presence, then drain queue.
    let renew_op = format!("renew-alice-{base}");
    let st = renew_presence(
        &sock,
        &nodes,
        "alice",
        1,
        now_ms() + lease_ms,
        &renew_op,
        timeout,
    )
    .await?;
    println!("OFFLINE_DEMO,RENEW,{st:?}");

    // While alice was offline, bob claimed valve-3 online and was granted it.
    let bob_r = bob_leases.call(&bob_leases.op(LeaseAction::Claim, &valve, 60_000, 0)).await;
    println!("OFFLINE_DEMO,ONLINE_CLAIM,bob,{valve},{:?}", bob_r.status);
    if bob_r.status != LeaseStatus::Confirmed {
        return Err(format!("bob's online claim should be confirmed, got {bob_r:?}"));
    }

    let bob_addr: SocketAddr = bob_rec.endpoint.parse().map_err(|e| format!("{e}"))?;
    let bob_rx = {
        let s = Arc::clone(&bob);
        tokio::spawn(async move {
            if let Some(msg) = recv_peer_msg(s.as_ref(), timeout).await {
                println!(
                    "OFFLINE_DEMO,P2P_REPLAY,bob_got={},hop={}",
                    msg.msg_id, msg.hop
                );
                return Ok(msg.msg_id);
            }
            Err::<String, String>("bob did not receive replayed P2P summary".into())
        })
    };

    let t0 = Instant::now();
    let mut replayed = 0usize;
    let mut conflicts = 0usize;
    for op in q.drain_ready() {
        match op {
            OfflineOp::Summary {
                incident_id, text, zone, seq, ..
            } => {
                let msg = PeerMessage::new_summary("alice", zone, &incident_id, &text, DEFAULT_TTL_HOPS);
                send_peer(&sock, bob_addr, &msg).await?;
                println!(
                    "OFFLINE_DEMO,REPLAY_SUMMARY,seq={seq},{incident_id},t_ms={:.1}",
                    t0.elapsed().as_secs_f64() * 1000.0
                );
            }
            OfflineOp::SpeculativeClaim { op, seq, queued_ms } => {
                let (state, reply) = reconcile_claim(&alice_leases, &op, queued_ms).await;
                let holder = reply.and_then(|r| r.lease).map(|l| l.holder_id).unwrap_or_default();
                println!(
                    "OFFLINE_DEMO,REPLAY_CLAIM,seq={seq},{},{state:?},holder={holder},t_ms={:.1}",
                    op.resource_id,
                    t0.elapsed().as_secs_f64() * 1000.0
                );
                if state == LocalState::Conflict {
                    conflicts += 1;
                }
                if state == LocalState::Speculative {
                    // No majority answered: keep it (same seq and age) for the next reconnect.
                    q.enqueue(OfflineOp::SpeculativeClaim { op, queued_ms, seq });
                }
            }
        }
        replayed += 1;
    }
    println!(
        "OFFLINE_DEMO,REPLAYED={replayed},SUPERSEDED={},CONFLICTS={conflicts}",
        q.superseded_count()
    );
    if conflicts != 1 {
        return Err(format!("expected 1 conflict after replay, got {conflicts}"));
    }
    let reconcile_ms = t0.elapsed().as_secs_f64() * 1000.0;
    println!("OFFLINE_DEMO,RECONCILE_MS={:.3}", reconcile_ms);
    bob_rx.await.map_err(|e| e.to_string())??;
    println!("OFFLINE_DEMO,OK");
    Ok(())
}

/// Full Phase 1 + Phase 2 end-to-end flow:
/// Presence register & discovery -> Phase 1 cloud plan -> direct P2P dissemination
/// (with duplicate suppression + bounded multi-hop forwarding) -> Paxos resource lease
/// + 3-node convergence check -> offline disconnect, speculative claim & reconciliation.
pub async fn run_e2e_demo() -> Result<(), String> {
    let nodes = cloud_nodes()?;
    let timeout = Duration::from_millis(env_u64("RM_CLIENT_TIMEOUT_MS", 8000)?);
    let lease_ms = env_u64("RM_PRESENCE_LEASE_MS", 30_000)?;
    let alice_sock = Arc::new(bind_client_socket().await?);
    let bob_sock = Arc::new(bind_client_socket().await?);
    let charlie_sock = Arc::new(bind_client_socket().await?);
    let base = now_ms();

    let alice = PresenceRecord {
        user_id: format!("alice-e2e-{base}"),
        role: PresenceRole::VolunteerResponder,
        zone: 0,
        capabilities: vec![Capability::Medical, Capability::Logistics],
        resources: vec![],
        endpoint: advertise_endpoint(alice_sock.as_ref())?,
        lease_until_ms: base + lease_ms,
        version: 1,
        op_id: format!("reg-alice-e2e-{base}"),
    };
    let bob = PresenceRecord {
        user_id: format!("bob-e2e-{base}"),
        role: PresenceRole::VolunteerResponder,
        zone: 0,
        capabilities: vec![Capability::Medical, Capability::Logistics],
        resources: vec![],
        endpoint: advertise_endpoint(bob_sock.as_ref())?,
        lease_until_ms: base + lease_ms,
        version: 1,
        op_id: format!("reg-bob-e2e-{base}"),
    };
    let charlie = PresenceRecord {
        user_id: format!("charlie-e2e-{base}"),
        role: PresenceRole::CampusClient,
        zone: 0,
        capabilities: vec![Capability::Medical],
        resources: vec![],
        endpoint: advertise_endpoint(charlie_sock.as_ref())?,
        lease_until_ms: base + lease_ms,
        version: 1,
        op_id: format!("reg-charlie-e2e-{base}"),
    };

    // 1. Replicated Presence Registration & Discovery
    let st_a = register_presence(alice_sock.as_ref(), &nodes, &alice, timeout).await?;
    let st_b = register_presence(bob_sock.as_ref(), &nodes, &bob, timeout).await?;
    let st_c = register_presence(charlie_sock.as_ref(), &nodes, &charlie, timeout).await?;
    println!("E2E_DEMO,REGISTER,alice={st_a:?},bob={st_b:?},charlie={st_c:?}");
    if st_a != PresenceStatus::Ok || st_b != PresenceStatus::Ok || st_c != PresenceStatus::Ok {
        return Err(format!(
            "e2e presence register failed: {st_a:?}/{st_b:?}/{st_c:?}"
        ));
    }

    let peers = discovery_query(alice_sock.as_ref(), &nodes, DiscoveryFilter::Zone(0), timeout).await?;
    let bob_ep = peers
        .iter()
        .find(|p| p.user_id == bob.user_id)
        .map(|p| p.endpoint.clone())
        .ok_or("bob not found in zone 0 discovery result")?;
    let charlie_ep = peers
        .iter()
        .find(|p| p.user_id == charlie.user_id)
        .map(|p| p.endpoint.clone())
        .ok_or("charlie not found in zone 0 discovery result")?;
    println!("E2E_DEMO,DISCOVERY,zone0,count={},bob_ep={bob_ep},charlie_ep={charlie_ep}", peers.len());

    // 2. Phase 1 Cloud Incident Planning (election + quorum replication)
    let req = IncidentRequest {
        request_id: format!("e2e-{base}"),
        incident_id: format!("inc-e2e-{base}"),
        reporter_id: alice.user_id.clone(),
        category: IncidentCategory::MedicalTechnicalAssistance,
        location_zone: 0,
        severity: 5,
        timestamp_ms: base,
        status: IncidentStatus::Open,
        ttl_secs: 600,
    };
    let reply_to = alice_sock.local_addr().map_err(|e| e.to_string())?;
    let bytes = serde_json::to_vec(&Msg::Request {
        req: req.clone(),
        reply_to,
    })
    .map_err(|e| e.to_string())?;
    for addr in &nodes {
        let _ = alice_sock.send_to(&bytes, addr).await;
    }
    let mut buf = vec![0u8; 65535];
    let plan = {
        let deadline = Instant::now() + timeout;
        loop {
            let rem = deadline.saturating_duration_since(Instant::now());
            let Ok(Ok((n, _))) = tokio::time::timeout(rem, alice_sock.recv_from(&mut buf)).await else {
                return Err("e2e plan timed out".into());
            };
            if let Ok(Msg::Reply { plan, .. }) = serde_json::from_slice::<Msg>(&buf[..n]) {
                if plan.request_id == req.request_id {
                    break plan;
                }
            }
        }
    };
    println!(
        "E2E_DEMO,PLAN,processed_by={},responders={:?},resources={:?},route={:?}",
        plan.processed_by_node,
        plan.assigned_responders,
        plan.assigned_resources,
        plan.recommended_route
    );

    // 3. Direct P2P Dissemination with Duplicate Suppression & Bounded Multi-Hop Forwarding
    let bob_addr: SocketAddr = bob_ep.parse().map_err(|e| format!("{e}"))?;
    let run_suffix = format!("-e2e-{base}");
    let bob_peers: Vec<(String, SocketAddr, ZoneId)> = peers
        .iter()
        .filter(|p| p.user_id.ends_with(&run_suffix))
        .filter_map(|p| {
            p.endpoint
                .parse::<SocketAddr>()
                .ok()
                .map(|a| (p.user_id.clone(), a, p.zone))
        })
        .collect();
    let alice_ep_addr: Option<SocketAddr> = alice.endpoint.parse().ok();
    let bob_id = bob.user_id.clone();
    let charlie_rx = {
        let s = Arc::clone(&charlie_sock);
        tokio::spawn(async move {
            let msg = recv_peer_msg(s.as_ref(), timeout)
                .await
                .ok_or_else(|| "charlie did not receive forwarded P2P message".to_string())?;
            println!("E2E_DEMO,P2P_HOP,charlie_got={},hop={},ttl={}", msg.msg_id, msg.hop, msg.ttl_hops);
            if msg.hop != 1 {
                return Err(format!("expected charlie to receive hop=1, got {}", msg.hop));
            }
            Ok::<String, String>(msg.msg_id)
        })
    };
    let bob_rx = {
        let s = Arc::clone(&bob_sock);
        tokio::spawn(async move {
            let seen = SeenCache::new(DEFAULT_SEEN_CAP);
            let mut accepted = 0usize;
            let mut dup_suppressed = 0usize;
            let mut forwarded = 0usize;
            let deadline = Instant::now() + timeout;
            while accepted < 1 || dup_suppressed < 1 {
                let rem = deadline.saturating_duration_since(Instant::now());
                let Some(msg) = recv_peer_msg(s.as_ref(), rem).await else {
                    break;
                };
                if !seen.insert_if_new(&msg.msg_id) {
                    dup_suppressed += 1;
                    continue;
                }
                accepted += 1;
                println!("E2E_DEMO,P2P,bob_got={},hop={}", msg.msg_id, msg.hop);
                if let Some(fwd) = msg.forwarded(&bob_id) {
                    for addr in forward_targets(&bob_peers, &msg, &bob_id, alice_ep_addr, DEFAULT_FANOUT) {
                        let _ = send_peer(s.as_ref(), addr, &fwd).await;
                        forwarded += 1;
                    }
                }
            }
            if accepted != 1 || dup_suppressed != 1 || forwarded < 1 {
                return Err(format!(
                    "bob P2P dissemination check failed: accepted={accepted}, dup_suppressed={dup_suppressed}, forwarded={forwarded}"
                ));
            }
            println!(
                "E2E_DEMO,P2P_DISSEM,accepted={accepted},dup_suppressed={dup_suppressed},forwarded={forwarded}"
            );
            Ok::<(), String>(())
        })
    };

    let notice = PeerMessage {
        msg_id: format!("assign-{}-{base}", plan.incident_id),
        origin: alice.user_id.clone(),
        from_user: alice.user_id.clone(),
        hop: 0,
        ttl_hops: 2,
        zone: 0,
        sent_ms: now_ms(),
        payload: PeerPayload::AssignUpdate {
            incident_id: plan.incident_id.clone(),
            assignee: plan
                .assigned_responders
                .first()
                .cloned()
                .unwrap_or_else(|| alice.user_id.clone()),
            status: "assigned".into(),
        },
    };
    // Send original + duplicate to prove duplicate suppression on bob and bounded hop to charlie.
    send_peer(alice_sock.as_ref(), bob_addr, &notice).await?;
    send_peer(alice_sock.as_ref(), bob_addr, &notice).await?;
    bob_rx.await.map_err(|e| e.to_string())??;
    charlie_rx.await.map_err(|e| e.to_string())??;

    // 4. Paxos Resource Lease + 3-Node Committed-State Convergence Check
    let resource = plan
        .assigned_resources
        .first()
        .map(|r| format!("{r}-{base}"))
        .unwrap_or_else(|| format!("medkit-e2e-{base}"));
    let alice_leases = LeaseClient::new(&alice.user_id, nodes.clone());
    let bob_leases = LeaseClient::new(&bob.user_id, nodes.clone());
    let claim_a = alice_leases
        .call(&alice_leases.op(LeaseAction::Claim, &resource, 60_000, 0))
        .await;
    if claim_a.status != LeaseStatus::Confirmed {
        return Err(format!("alice lease claim failed: {claim_a:?}"));
    }
    let committed = claim_a
        .lease
        .as_ref()
        .ok_or("confirmed lease reply missing lease payload")?;
    println!(
        "E2E_DEMO,LEASE_GRANTED,resource={resource},holder={},version={},token={}",
        committed.holder_id, committed.version, committed.token
    );
    sleep(Duration::from_millis(100)).await;
    let views = alice_leases.query_all(&resource).await;
    if views.len() != nodes.len() {
        return Err(format!("expected {} node lease views, got {}", nodes.len(), views.len()));
    }
    for (node, lease) in &views {
        let l = lease
            .as_ref()
            .ok_or_else(|| format!("node {node} missing committed lease for {resource}"))?;
        if l.holder_id != alice.user_id || l.version != committed.version || l.token != committed.token {
            return Err(format!("node {node} diverged: got {l:?}, expected {committed:?}"));
        }
    }
    println!(
        "E2E_DEMO,CONVERGENCE,nodes={},version={},holder={},token={}",
        views.len(),
        committed.version,
        committed.holder_id,
        committed.token
    );

    // 5. Offline Disconnect -> Speculative Queue -> Reconnect -> Replay & Conflict Reconciliation
    let q = OfflineQueue::from_env();
    q.push_summary(&plan.incident_id, "bob offline update v1 (obsolete)", 0);
    q.push_summary(&plan.incident_id, "bob offline update v2 (latest)", 0);
    q.push_speculative_claim(bob_leases.op(LeaseAction::Claim, &resource, 60_000, 0));

    let renew_op = format!("renew-bob-e2e-{base}");
    let renew_st = renew_presence(
        bob_sock.as_ref(),
        &nodes,
        &bob.user_id,
        1,
        now_ms() + lease_ms,
        &renew_op,
        timeout,
    )
    .await?;
    if renew_st != PresenceStatus::Ok {
        return Err(format!("bob reconnect renew failed: {renew_st:?}"));
    }

    let alice_addr: SocketAddr = alice.endpoint.parse().map_err(|e| format!("{e}"))?;
    let alice_rx = {
        let s = Arc::clone(&alice_sock);
        tokio::spawn(async move {
            let msg = recv_peer_msg(s.as_ref(), timeout)
                .await
                .ok_or_else(|| "alice did not receive bob's replayed offline summary".to_string())?;
            println!("E2E_DEMO,OFFLINE_P2P,alice_got={}", msg.msg_id);
            Ok::<(), String>(())
        })
    };

    let mut conflicts = 0usize;
    let mut replayed = 0usize;
    for op in q.drain_ready() {
        match op {
            OfflineOp::Summary {
                incident_id, text, zone, ..
            } => {
                let msg = PeerMessage::new_summary(&bob.user_id, zone, &incident_id, &text, DEFAULT_TTL_HOPS);
                send_peer(bob_sock.as_ref(), alice_addr, &msg).await?;
            }
            OfflineOp::SpeculativeClaim { op, queued_ms, .. } => {
                let (state, _reply) = reconcile_claim(&bob_leases, &op, queued_ms).await;
                println!("E2E_DEMO,OFFLINE_RECONCILE,resource={},state={state:?}", op.resource_id);
                if state == LocalState::Conflict {
                    conflicts += 1;
                }
            }
        }
        replayed += 1;
    }
    alice_rx.await.map_err(|e| e.to_string())??;
    if q.superseded_count() != 1 || conflicts != 1 {
        return Err(format!(
            "offline reconciliation check failed: replayed={replayed}, superseded={}, conflicts={conflicts}",
            q.superseded_count()
        ));
    }
    println!(
        "E2E_DEMO,OFFLINE_OK,replayed={replayed},superseded={},conflicts={conflicts}",
        q.superseded_count()
    );
    println!("E2E_DEMO,OK");
    Ok(())
}

fn cloud_nodes() -> Result<Vec<SocketAddr>, String> {
    Ok(parse_node_addresses(
        &env::var("RM_NODES")
            .unwrap_or_else(|_| "1@127.0.0.1:7001,2@127.0.0.1:7002,3@127.0.0.1:7003".into()),
    )?
    .into_iter()
    .map(|(_, a)| a)
    .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{net::UdpSocket, task::JoinSet};

    #[tokio::test]
    async fn concurrent_users_correlate_responses_and_isolate_delays() {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = server.local_addr().unwrap();
        let service = tokio::spawn(async move {
            let mut buf = vec![0u8; 16384];
            let mut tasks = JoinSet::new();
            let server = Arc::new(server);
            for _ in 0..4 {
                let (size, source) = server.recv_from(&mut buf).await.unwrap();
                let Msg::Request { req, reply_to } = serde_json::from_slice(&buf[..size]).unwrap()
                else {
                    panic!("expected request");
                };
                let response = Msg::Reply {
                    plan: ResponsePlan {
                        request_id: req.request_id.clone(),
                        incident_id: req.incident_id,
                        priority_score: 1.0,
                        assigned_responders: vec![],
                        assigned_resources: vec![],
                        recommended_route: vec![],
                        processed_by_node: 7,
                    },
                    under_replicated: false,
                };
                let server = Arc::clone(&server);
                tasks.spawn(async move {
                    if req.request_id.contains("user-0") {
                        sleep(Duration::from_millis(75)).await;
                        return;
                    }
                    let bytes = serde_json::to_vec(&response).unwrap();
                    server.send_to(&bytes, reply_to).await.unwrap();
                    let _ = source;
                });
            }
            while tasks.join_next().await.is_some() {}
        });
        let config = ClientConfig {
            node_addresses: vec![address],
            client_id: "test".into(),
            simulated_users: 4,
            requests_per_user: 1,
            max_in_flight: 4,
            request_timeout: Duration::from_millis(200),
            request_interval: Duration::ZERO,
        };
        let report = run_workload(config).await.unwrap();
        service.await.unwrap();
        assert_eq!(report.submitted, 4);
        assert_eq!(report.succeeded, 3);
        assert_eq!(report.failed, 1);
        assert_eq!(report.timed_out, 1);
        assert_eq!(report.max_concurrent_requests, 4);
        assert_eq!(report.per_node_requests.get(&7), Some(&3));
        assert!(report.mean_client_queue_wait_ms < 20.0);
    }
}
