//! Kills instances of the application in every way we can think of, and checks that each order is
//! still counted exactly once. Needs the stack in `dev/`: `. dev/env.sh`, then run with `--ignored`.

use std::os::unix::process::ExitStatusExt;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const RECORDS: &str = "3000000";
const CUSTOMERS: &str = "20000";

struct Test {
    name: String,
    rekey: bool,
    random: u64,
}

impl Test {
    fn new(name: &str, rekey: bool) -> Self {
        let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as u64;
        println!("{name}: seed {now}");
        Test {
            name: format!("{name}-{now}"),
            rekey,
            random: now,
        }
    }

    fn orders(&self, args: &[&str]) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_orders"));
        c.args(args);
        c
    }

    fn topic(&self) -> String {
        format!("{}-in", self.name)
    }

    fn output(&self) -> String {
        format!("{}-out", self.name)
    }

    /// `rate` is in orders per second.
    fn generate(&self, rate: &str) -> Child {
        self.orders(&["gen", "--topic", &self.topic(), "--partitions", "16"])
            .args([
                "--records",
                RECORDS,
                "--customers",
                CUSTOMERS,
                "--rate",
                rate,
            ])
            .spawn()
            .unwrap()
    }

    fn run(&self, args: &[&str]) -> Command {
        let mut c = self.orders(&["run", "--topic", &self.topic(), "--output", &self.output()]);
        c.args([
            "--app",
            &self.name,
            "--emit",
            "every",
            "--interval",
            "200",
            "--apply-every",
            "3",
        ])
        .args(args);
        if self.rekey {
            c.arg("--rekey");
        } else {
            // Less than half of the keys of a task, so that they are evicted and loaded all the time.
            c.args(["--state-memory", "300"]);
        }
        c.stdout(Stdio::null());
        c
    }

    fn random(&mut self, below: u64) -> u64 {
        self.random = self
            .random
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.random >> 33) % below
    }

    /// Somebody who only reads the state sees each committed order once, also while tasks run, crash and move.
    fn check_state(&self) {
        if self.rekey {
            return;
        }
        let args = ["state", "--app", &self.name, "--topic", &self.topic()];
        assert!(self.orders(&args).status().unwrap().success());
    }

    fn finish_and_check(&self) {
        let out = self
            .run(&["--until-end"])
            .stdout(Stdio::piped())
            .output()
            .unwrap();
        println!("{}", String::from_utf8_lossy(&out.stdout));
        assert!(out.status.success());
        let check = self
            .orders(&[
                "check",
                "--topic",
                &self.topic(),
                "--output",
                &self.output(),
            ])
            .args([
                "--records",
                RECORDS,
                "--customers",
                CUSTOMERS,
                "--every-change",
            ])
            .status()
            .unwrap();
        assert!(check.success());
        let topics = [self.topic(), self.output()];
        self.orders(&["drop"]).args(topics).status().unwrap();
    }
}

/// Crashes between all steps of a checkpoint.
#[test]
#[ignore = "needs the dev stack"]
fn at_every_step_of_a_checkpoint() {
    let mut t = Test::new("crash-steps", false);
    // Slow, because without new orders there are no checkpoints to crash in.
    let mut generator = t.generate("20000");
    std::thread::sleep(Duration::from_secs(1));
    let mut crashes = 0;
    for _ in 0..6 {
        for step in ["staged", "committed", "applied"] {
            let after = 1 + t.random(60);
            let status = t
                .run(&["--instance", "a", "--seconds", "20"])
                .env("KSTREAMS_CRASH", format!("{step}:{after}"))
                .stderr(Stdio::null())
                .status()
                .unwrap();
            crashes += i32::from(!status.success());
            t.check_state();
        }
    }
    println!("{crashes} crashes");
    assert!(crashes >= 15);
    generator.wait().unwrap();
    t.finish_and_check();
}

/// Two instances, one of them gets killed or stopped all the time.
fn kill_at_random(mut t: Test) {
    let mut generator = t.generate("100000");
    std::thread::sleep(Duration::from_secs(1));
    let mut instances: Vec<Child> = ["a", "b"]
        .iter()
        .map(|i| t.run(&["--instance", i]).spawn().unwrap())
        .collect();
    let started = Instant::now();
    let (mut kills, mut stops) = (0, 0);
    while started.elapsed() < Duration::from_secs(40) {
        std::thread::sleep(Duration::from_millis(200 + t.random(2500)));
        let i = t.random(2) as usize;
        if t.random(4) == 0 {
            let pid = instances[i].id().to_string();
            Command::new("kill").args(["-TERM", &pid]).status().unwrap();
            let status = instances[i].wait().unwrap();
            // It may not have come far enough to handle the signal.
            if status.signal() == Some(15) {
                kills += 1;
            } else {
                assert!(status.success(), "{status}");
                stops += 1;
            }
        } else {
            instances[i].kill().unwrap();
            instances[i].wait().unwrap();
            kills += 1;
        }
        t.check_state();
        // Sometimes as a new member, so that tasks move between the instances.
        let id = if t.random(2) == 0 {
            ["a", "b"][i].to_string()
        } else {
            format!("x{}", t.random(1000))
        };
        instances[i] = t.run(&["--instance", &id]).spawn().unwrap();
    }
    for mut i in instances {
        i.kill().unwrap();
        i.wait().unwrap();
    }
    println!("{kills} kills, {stops} clean stops");
    generator.wait().unwrap();
    t.finish_and_check();
}

#[test]
#[ignore = "needs the dev stack"]
fn at_random() {
    kill_at_random(Test::new("crash-random", false));
}

#[test]
#[ignore = "needs the dev stack"]
fn at_random_with_repartitioning() {
    kill_at_random(Test::new("crash-rekey", true));
}
