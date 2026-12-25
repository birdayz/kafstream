//! Kills the application while it keeps one row per key in an Iceberg table. Needs the stack in `dev/`:
//! `. dev/env.sh`, then run with `--ignored`.

use std::process::{Command, Stdio};
use std::time::Duration;

const RECORDS: &str = "3000000";
const CUSTOMERS: &str = "200000";

struct Test {
    name: String,
}

impl Test {
    fn orders(&self, command: &str) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_orders"));
        c.arg(command);
        c
    }

    fn run(&self, command: &str, seconds: &str) -> Command {
        let mut c = self.orders(command);
        let output = format!("{}-out", self.name);
        match command {
            "run" => c.args([
                "--topic",
                &self.name,
                "--output",
                &output,
                "--interval",
                "300",
            ]),
            _ => c.args(["--topic", &output]),
        };
        c.args(["--app", &self.name, "--iceberg", &self.table(), "--upsert"]);
        c.args(["--iceberg-interval", "1", "--seconds", seconds])
            .stdout(Stdio::null());
        c
    }

    fn table(&self) -> String {
        format!("test.{}", self.name.replace('-', "_"))
    }

    fn check(&self, records: &str) {
        let status = self
            .orders("check-table")
            .args(["--iceberg", &self.table(), "--upsert"])
            .args(["--records", records, "--customers", CUSTOMERS])
            .status()
            .unwrap();
        assert!(status.success());
    }
}

#[test]
#[ignore = "needs the dev stack"]
fn upserts_survive_crashes() {
    let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as u64;
    let t = Test {
        name: format!("upsert-{now}"),
    };
    let mut generator = t
        .orders("gen")
        .args(["--topic", &t.name, "--partitions", "16", "--rate", "20000"])
        .args(["--records", RECORDS, "--customers", CUSTOMERS])
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_secs(1));
    let mut crashes = 0;
    for round in 0..4 {
        for step in ["staged", "committed", "applied"] {
            // Every tenth commit is applied.
            let after = if step == "applied" { 1 } else { 1 + round };
            let status = t
                // Usually it crashes long before that.
                .run("run", "45")
                .args(["--instance", "a"])
                .env("KSTREAMS_CRASH", format!("iceberg-{step}:{after}"))
                .stderr(Stdio::null())
                .status()
                .unwrap();
            crashes += i32::from(!status.success());
        }
        let mut instance = t
            .run("run", "60")
            .args(["--instance", "a"])
            .spawn()
            .unwrap();
        std::thread::sleep(Duration::from_millis(3000 + (now >> round) % 1500));
        instance.kill().unwrap();
        instance.wait().unwrap();
    }
    println!("{crashes} crashes and 4 kills");
    assert!(crashes >= 10);
    generator.wait().unwrap();
    assert!(
        t.run("run", "20")
            .args(["--instance", "a"])
            .status()
            .unwrap()
            .success()
    );
    t.check(RECORDS);

    // More orders for the same customers, while nobody writes to the table.
    let more = [
        "--first",
        RECORDS,
        "--records",
        "1000000",
        "--customers",
        CUSTOMERS,
        "--partitions",
        "16",
    ];
    let status = t
        .orders("gen")
        .args(["--topic", &t.name])
        .args(more)
        .status()
        .unwrap();
    assert!(status.success());
    let output = format!("{}-out", t.name);
    let status = t
        .orders("run")
        .args([
            "--topic",
            &t.name,
            "--output",
            &output,
            "--app",
            &t.name,
            "--until-end",
        ])
        .stdout(Stdio::null())
        .status()
        .unwrap();
    assert!(status.success());
    // `sink` keeps its state in memory only, so it has to build the index from the table.
    println!("without the index");
    assert!(t.run("sink", "10").status().unwrap().success());
    t.check("4000000");
}
