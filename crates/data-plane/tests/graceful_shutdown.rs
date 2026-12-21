//! The `data_plane` binary on SIGTERM: it refuses writes with 503, writes
//! every refreshed window still queued for the persist threads, and exits
//! 0; a data plane restarted over the same view files answers from them.

mod common;

use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use prometheus_remote_write::{encode, Label, Sample, TimeSeries, WriteRequest};
use serde_json::{json, Value};

const SUM: &str = "sum by (job) (sum_over_time(data[30s]))";

/// The binary serving `plan` on `port` over the views in `view_dir`, the
/// stream starting at `stream_start_s`, each window's write delayed by
/// `persist_delay_ms`.
fn start(
    plan: &Path,
    view_dir: &Path,
    port: u16,
    stream_start_s: i64,
    persist_delay_ms: u64,
) -> Child {
    Command::new(env!("CARGO_BIN_EXE_data_plane"))
        .arg("--plan")
        .arg(plan)
        .arg("--view-dir")
        .arg(view_dir)
        .args(["--listen", &format!("127.0.0.1:{port}")])
        .args(["--no-forward", "--allowed-lateness-ms", "0"])
        .args(["--stream-start-ms", &(stream_start_s * 1000).to_string()])
        .args(["--persist-threads", "1"])
        .args(["--persist-delay-ms", &persist_delay_ms.to_string()])
        .env("RUST_LOG", "info")
        .spawn()
        .unwrap()
}

/// A port free when asked.
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Waits until the binary on `port` is ready.
async fn wait_ready(client: &reqwest::Client, port: u16) {
    let started = Instant::now();
    loop {
        let ready = client
            .get(format!("http://127.0.0.1:{port}/-/ready"))
            .send()
            .await;
        if ready.is_ok_and(|r| r.status().is_success()) {
            return;
        }
        assert!(started.elapsed() < Duration::from_secs(60), "not ready");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Remote Writes one sample per second in `(from_s, to_s]` for jobs `a`
/// and `b`; returns the status, `None` when the data plane is gone.
async fn write(client: &reqwest::Client, port: u16, from_s: i64, to_s: i64) -> Option<u16> {
    let timeseries = ["a", "b"]
        .iter()
        .map(|job| TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "data".into(),
                },
                Label {
                    name: "job".into(),
                    value: (*job).into(),
                },
            ],
            samples: (from_s + 1..=to_s)
                .map(|s| Sample {
                    timestamp: s * 1000,
                    value: (s % 97) as f64,
                })
                .collect(),
        })
        .collect();
    client
        .post(format!("http://127.0.0.1:{port}/api/v1/write"))
        .body(encode(&WriteRequest { timeseries }))
        .send()
        .await
        .ok()
        .map(|response| response.status().as_u16())
}

async fn query(client: &reqwest::Client, port: u16, time_s: i64) -> (u16, Value) {
    let response = client
        .get(format!(
            "http://127.0.0.1:{port}{}",
            common::instant_uri(SUM, time_s)
        ))
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    (status, response.json().await.unwrap_or(Value::Null))
}

/// The value of the first `/metrics` line starting with `prefix`.
async fn metric(client: &reqwest::Client, port: u16, prefix: &str) -> f64 {
    let text = client
        .get(format!("http://127.0.0.1:{port}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    text.lines()
        .find(|l| l.starts_with(prefix))
        .unwrap_or_else(|| panic!("{prefix} missing"))
        .rsplit(' ')
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

/// Waits up to `timeout` for `child` to exit.
fn wait_exit(child: &mut Child, timeout: Duration) -> std::process::ExitStatus {
    let started = Instant::now();
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if started.elapsed() > timeout {
            let _ = child.kill();
            panic!("the data plane did not exit within {timeout:?}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// SIGTERM while refreshed windows wait in the persist queue (a slow disk):
/// writes get 503 from then on, the queued windows are written before the
/// binary exits 0, and a restart answers from them as before the stop.
#[tokio::test(flavor = "multi_thread")]
async fn sigterm_writes_the_queued_windows_before_exiting() {
    let dir: PathBuf =
        std::env::temp_dir().join(format!("asap-graceful-shutdown-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let plan = dir.join("plan.json");
    std::fs::write(&plan, common::one_query_plan_json(SUM, 2, json!({}))).unwrap();
    let view_dir = dir.join("views");
    // Event time near the wall clock, so no sample is too old or too far
    // ahead; windows are 10 s wide.
    let now_s = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let start_s = now_s / 10 * 10 - 120;
    let client = reqwest::Client::new();

    let port = free_port();
    let mut data_plane = start(&plan, &view_dir, port, start_s, 400);
    wait_ready(&client, port).await;
    // Samples through 61 s close the windows through 60 s; each window's
    // write then waits 400 ms in the persist queue.
    assert_eq!(write(&client, port, start_s, start_s + 61).await, Some(204));
    let started = Instant::now();
    let before = loop {
        let (status, body) = query(&client, port, start_s + 60).await;
        if status == 200 {
            break body;
        }
        assert!(started.elapsed() < Duration::from_secs(30), "{body}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(!before["data"]["result"].as_array().unwrap().is_empty());
    assert!(metric(&client, port, "asap_persist_backlog_windows").await > 0.0);

    // SAFETY: a plain kill(2) of the child this test started.
    assert_eq!(
        unsafe { libc::kill(data_plane.id() as i32, libc::SIGTERM) },
        0
    );
    // Writes are refused while the queue is written.
    let started = Instant::now();
    loop {
        match write(&client, port, start_s + 60, start_s + 61).await {
            Some(503) => break,
            Some(204) => {
                assert!(started.elapsed() < Duration::from_secs(5), "writes taken");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Some(status) => panic!("write answered {status}"),
            None => panic!("the data plane exited without writing the queued windows"),
        }
    }
    let status = wait_exit(&mut data_plane, Duration::from_secs(30));
    assert!(status.success(), "{status}");

    let port = free_port();
    let mut data_plane = start(&plan, &view_dir, port, start_s, 0);
    wait_ready(&client, port).await;
    let (status, after) = query(&client, port, start_s + 60).await;
    data_plane.kill().unwrap();
    let _ = data_plane.wait();
    assert_eq!(status, 200, "{after}");
    assert_eq!(after, before);
    std::fs::remove_dir_all(&dir).unwrap();
}
