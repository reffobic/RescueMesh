mod client;
mod dir_primary;
mod directory;
mod dissemination;
mod election;
mod fault_tolerance;
mod lease;
mod lease_client;
mod node;
mod offline;
mod p2p;
mod planner;
mod snapshot;
mod types;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mode = std::env::args().nth(1).unwrap_or_else(|| "node".into());
    match mode.as_str() {
        "node" => {
            let peers =
                client::parse_node_addresses(&std::env::var("RM_NODES").unwrap_or_else(|_| {
                    "1@127.0.0.1:7001,2@127.0.0.1:7002,3@127.0.0.1:7003".into()
                }))?;
            let id: u32 = std::env::var("RM_NODE_ID")
                .unwrap_or_else(|_| "1".into())
                .parse()?;
            let node = node::Node::new(
                id,
                peers,
                std::sync::Arc::new(election::LoadAwareBully::new()),
                std::sync::Arc::new(election::Config::from_env()),
            )
            .await;
            node.spawn_loops();
            println!("RescueMesh node {} listening; {}", node.id, node.stats());
            std::future::pending::<()>().await;
        }
        "client" => {
            let report = client::run_workload(client::ClientConfig::from_env()?).await?;
            println!(
                "CLIENT_METRICS,submitted={},succeeded={},failed={},timed_out={},mean_ms={:.2},median_ms={:.2},p95_ms={:.2},p99_ms={:.2},throughput_rps={:.2},queue_wait_ms={:.2},max_in_flight={},per_node={:?}",
                report.submitted,
                report.succeeded,
                report.failed,
                report.timed_out,
                report.mean_latency_ms,
                report.median_latency_ms,
                report.p95_latency_ms,
                report.p99_latency_ms,
                report.throughput_rps,
                report.mean_client_queue_wait_ms,
                report.max_concurrent_requests,
                report.per_node_requests
            );
            let rel = std::sync::atomic::Ordering::Relaxed;
            let retried = client::RETRIED.load(rel);
            let retried_ok = client::RETRIED_OK.load(rel);
            println!(
                "CLIENT_RETRY,submitted={},retried={},retried_ok={},resend_rounds={},retry_rate={:.4},retry_success_rate={:.4}",
                report.submitted,
                retried,
                retried_ok,
                client::RESEND_ROUNDS.load(rel),
                retried as f64 / report.submitted.max(1) as f64,
                retried_ok as f64 / retried.max(1) as f64
            );
        }
        "p2p-demo" => {
            let scenario = std::env::args().nth(2).unwrap_or_else(|| "all".into());
            dissemination::demo::run_demo(&scenario).await?;
        }
        "discover" => {
            client::run_discovery_demo().await?;
        }
        "p2p" => {
            client::run_p2p_demo().await?;
        }
        "conflict" => {
            client::run_conflict_demo().await?;
        }
        "offline" => {
            client::run_offline_demo().await?;
        }
        "e2e" => {
            client::run_e2e_demo().await?;
        }
        "lease" => {
            let args: Vec<String> = std::env::args().skip(2).collect();
            lease_client::run_cli(&args).await?;
        }
        "lease-demo" => lease_client::run_demo().await?,
        "lease-scenario" => lease_client::run_scenario().await?,
        "lease-bench" => lease_client::run_bench().await?,
        _ => {
            return Err(
                "usage: rescue_mesh [node|client|discover|p2p|conflict|offline|e2e|lease|lease-demo|lease-scenario|lease-bench|p2p-demo [all|A..G]]"
                    .into(),
            )
        }
    }
    Ok(())
}
