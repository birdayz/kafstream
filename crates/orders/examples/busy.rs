//! A CPU benchmark for `Processor`, on a topic made by `orders gen`. See BENCHMARKS.md.
//! `busy APP TOPIC THREADS RECORDS READS ROUNDS` needs a fresh app name and the exact
//! record count. READS is the number of Map lookups, ROUNDS adds work without more I/O.

use kafstream::{
    App, Config, Context, Map, Processor, Record, Result, State, Stores, Topic, Topology,
};
use std::time::{Duration, Instant};

#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Stores)]
struct History {
    count: State<u64>,
    recent: Map<u64, u64>,
}

struct Work {
    reads: u64,
    rounds: u64,
}

impl Processor for Work {
    type Key = String;
    type In<'a> = Vec<u8>;
    type Out = u64;
    type State = History;

    async fn process(
        &self,
        s: &mut History,
        r: Record<String, Self::In<'_>>,
        cx: &mut Context<'_, u64>,
    ) -> Result<()> {
        let count = s.count.get_or_insert_default();
        *count += 1;
        let n = *count;
        let mut sum = r.value.len() as u64;
        for i in 0..self.reads {
            sum += s.recent.get(&((n + i) % 8)).await.copied().unwrap_or(0);
        }
        if self.reads != 0 {
            s.recent.put(&(n % 8), n);
        }
        // Give every record the same amount of CPU work, even those without output.
        for _ in 0..self.rounds {
            sum = sum.wrapping_mul(1234567).rotate_left(7) ^ n;
        }
        std::hint::black_box(sum);
        if n.is_multiple_of(4) {
            cx.send(sum).await;
        }
        Ok(())
    }
}

fn main() {
    let mut args = std::env::args().skip(1);
    let id = args
        .next()
        .expect("busy APP TOPIC THREADS RECORDS READS ROUNDS");
    let topic = args.next().unwrap();
    let threads = args.next().unwrap().parse().unwrap();
    let end: u64 = args.next().unwrap().parse().unwrap();
    let reads = args.next().unwrap().parse().unwrap();
    let rounds = args.next().unwrap().parse().unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async move {
        let t = Topology::new(&id);
        t.stream(Topic::<String, Vec<u8>>::named(topic))
            .process_with(Work { reads, rounds })
            .to(Topic::named(format!("{id}-out")));
        let config = Config {
            threads,
            ..Config::from_env().unwrap()
        };
        let app = App::new(t, config);
        let stats = app.stats();
        let started = Instant::now();
        app.run_until(async {
            loop {
                tokio::time::sleep(Duration::from_millis(50)).await;
                if stats.snapshot().input >= end {
                    break;
                }
            }
        })
        .await
        .unwrap();
        let s = stats.snapshot();
        println!(
            "input {} records in {:.3} s",
            s.input,
            started.elapsed().as_secs_f64()
        );
        println!("output {} records", s.output);
        println!("loaded {}", s.loaded);
        println!("task restarts {}", s.restarts);
        println!(
            "checkpoint p50 {:.0} ms, p99 {:.0} ms",
            stats.checkpoint.quantile(0.5),
            stats.checkpoint.quantile(0.99)
        );
    });
}
