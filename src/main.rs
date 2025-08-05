use reqwest::Client;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Instant;
use tokio::{task, time};

#[tokio::main]
async fn main() {
    // 🔧 Config
    let url = "https://httpbin.org/get"; // <- change port/path as needed
    let total_requests = 200;
    let concurrency = 100;
    let requests_per_worker = total_requests / concurrency;

    // 📊 Stats
    let success_count = Arc::new(AtomicUsize::new(0));
    let failure_count = Arc::new(AtomicUsize::new(0));
    let total_latency = Arc::new(AtomicUsize::new(0)); // in microseconds

    let client = Arc::new(Client::new());
    let start = Instant::now();

    // 🟡 Print initial table header
    println!("\n| {:<12} | {:<12} |", "Success", "Failed");
    println!("|--------------|--------------|");

    // 🟡 Live Updater (in-place)
    {
        let success = success_count.clone();
        let failure = failure_count.clone();
        tokio::spawn(async move {
            loop {
                let ok = success.load(Ordering::Relaxed);
                let fail = failure.load(Ordering::Relaxed);

                // Move cursor up 1 line, overwrite the row
                print!("\x1B[1A\r| {:<12} | {:<12} |\n", ok, fail);
                // flush the output to force immediate display
                use std::io::{stdout, Write};
                stdout().flush().unwrap();

                time::sleep(time::Duration::from_secs(1)).await;
            }
        });
    }

    let mut handles = Vec::new();

    for _ in 0..concurrency {
        let client = client.clone();
        let url = url.to_string();
        let success = success_count.clone();
        let failure = failure_count.clone();
        let latency = total_latency.clone();

        let handle = task::spawn(async move {
            for _ in 0..requests_per_worker {
                let req_start = Instant::now();
                let res = client.get(&url).send().await;
                let elapsed_us = req_start.elapsed().as_micros() as usize;

                match res {
                    Ok(resp) if resp.status().is_success() => {
                        success.fetch_add(1, Ordering::Relaxed);
                        latency.fetch_add(elapsed_us, Ordering::Relaxed);
                    }
                    _ => {
                        failure.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        });

        handles.push(handle);
    }

    // Wait for all workers
    for h in handles {
        let _ = h.await;
    }

    // Final results
    let total_time = start.elapsed().as_secs_f64();
    let ok = success_count.load(Ordering::Relaxed);
    let failed = failure_count.load(Ordering::Relaxed);
    let total_latency_us = total_latency.load(Ordering::Relaxed);

    let avg_latency_ms = if ok > 0 {
        total_latency_us as f64 / ok as f64 / 1000.0
    } else {
        0.0
    };

    let rps = ok as f64 / total_time;

    println!("\n=== Load Test Results ===");
    println!("Total Requests  : {}", total_requests);
    println!("Success         : {}", ok);
    println!("Failed          : {}", failed);
    println!("Elapsed Time    : {:.2} sec", total_time);
    println!("Average Latency : {:.2} ms", avg_latency_ms);
    println!("Requests/sec    : {:.2}", rps);
}
