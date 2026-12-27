//! Kills the application while it keeps one row per key in an Iceberg table. Needs the stack in `dev/`:
//! `. dev/env.sh`, then run with `--ignored`.

use std::os::unix::process::ExitStatusExt;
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

    fn run(&self, seconds: &str) -> Command {
        let mut c = self.orders("run");
        c.args([
            "--topic",
            &self.name,
            "--output",
            &format!("{}-out", self.name),
            "--interval",
            "300",
        ]);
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
            let after = if step == "applied" { 1 } else { 1 + round };
            let output = t
                // Usually it crashes long before that.
                .run("45")
                .args(["--instance", "a"])
                .env("KSTREAMS_CRASH", format!("iceberg-{step}:{after}"))
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_eq!(
                output.status.signal(),
                Some(libc::SIGABRT),
                "{step}: {stderr}"
            );
            assert!(
                stderr.contains(&format!("KSTREAMS_CRASH: iceberg-{step}")),
                "{step}: {stderr}"
            );
            crashes += 1;
        }
        let mut instance = t.run("60").args(["--instance", "a"]).spawn().unwrap();
        std::thread::sleep(Duration::from_millis(3000 + (now >> round) % 1500));
        instance.kill().unwrap();
        assert_eq!(instance.wait().unwrap().signal(), Some(libc::SIGKILL));
    }
    println!("{crashes} crashes and 4 kills");
    assert_eq!(crashes, 12);
    assert!(generator.wait().unwrap().success());
    assert!(
        t.run("20")
            .args(["--instance", "a"])
            .status()
            .unwrap()
            .success()
    );
    t.check(RECORDS);

    // DuckDB deletes 100 rows that the next million orders will change. The index
    // has to follow another program's snapshot, not just our own commits.
    let status = Command::new("uv")
        .args(["run", "--with", "duckdb==2.0.1", "python", "-c", r#"
import duckdb, sys
db = duckdb.connect()
db.execute('INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs')
db.execute("ATTACH 'dev' AS lake (TYPE iceberg, ENDPOINT 'http://127.0.0.1:18181/catalog', AUTHORIZATION_TYPE 'none')")
table = sys.argv[1]
count = lambda: db.sql(f'SELECT count(*) FROM lake.{table}').fetchall()[0][0]
before = count()
columns = 'customer, _task, _checkpoint, _row, _timestamp, orders, amount_cents, largest_cents, last_order_ms, last_item'
kept = db.sql(f"SELECT {columns} FROM lake.{table} WHERE customer >= 'c00000100' ORDER BY customer").fetchall()
db.execute(f"DELETE FROM lake.{table} WHERE customer < 'c00000100'")
assert before - count() == 100
assert db.sql(f'SELECT {columns} FROM lake.{table} ORDER BY customer').fetchall() == kept
"#, &t.table()])
        .status().unwrap();
    assert!(status.success());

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
    let output = t
        .run("30")
        .args(["--instance", "a"])
        .env("RUST_LOG", "warn")
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    for p in 0..16 {
        let message = format!(
            "{}: building the index of partition {p} from the table",
            t.table()
        );
        assert!(stderr.contains(&message), "missing {message}: {stderr}");
    }
    t.check("4000000");
}
