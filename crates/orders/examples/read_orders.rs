//! Compare the same paid-order projection. No Kafka, state or output in the timed region.
use buffa::HasMessageView;
use kafstream::Value;
use std::hint::black_box;
use std::time::Instant;

#[allow(dead_code)]
mod shop {
    include!(concat!(env!("OUT_DIR"), "/shop.v1.rs"));
}
#[allow(unused_imports, clippy::derivable_impls)]
mod buffa_shop {
    include!(concat!(env!("OUT_DIR"), "/shop.v1.mod.rs"));
}
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn prost_read(bytes: &[u8]) -> i64 {
    let o = shop::Order::read(bytes).unwrap();
    if o.status() == shop::Status::Paid {
        o.amount_cents
    } else {
        0
    }
}
fn buffa_read(bytes: &[u8]) -> i64 {
    let o = buffa_shop::Order::read(bytes).unwrap();
    if o.status == buffa_shop::Status::Paid {
        o.amount_cents
    } else {
        0
    }
}
fn view_read(bytes: &[u8]) -> i64 {
    let o = buffa_shop::Order::decode_view(bytes).unwrap();
    if o.status == buffa_shop::Status::Paid {
        o.amount_cents
    } else {
        0
    }
}

fn measure(rows: &[Vec<u8>], read: fn(&[u8]) -> i64) -> f64 {
    let start = Instant::now();
    for _ in 0..64 {
        black_box(rows.iter().map(|b| read(black_box(b))).sum::<i64>());
    }
    start.elapsed().as_secs_f64() * 1e9 / (64 * rows.len()) as f64
}

fn main() {
    let rows: Vec<_> = (1..=16384)
        .map(|i| {
            let paid = i % 4 != 0;
            let order = shop::Order {
                customer: format!("c{i:08}"),
                amount_cents: i * 31,
                currency: "EUR".into(),
                status: if paid {
                    shop::Status::Paid
                } else {
                    shop::Status::Refunded
                }
                .into(),
                item: format!("item-{i:06}"),
                quantity: 3,
                created_ms: 1700000000000 + i,
                note: "x".repeat(144),
            };
            let bytes = prost::Message::encode_to_vec(&order);
            for read in [prost_read, buffa_read, view_read] {
                assert_eq!(read(&bytes), if paid { order.amount_cents } else { 0 });
            }
            bytes
        })
        .collect();
    let mut readers = [
        ("prost", prost_read as fn(&[u8]) -> i64),
        ("buffa", buffa_read),
        ("view", view_read),
    ];
    for round in 0..=9 {
        for (name, read) in readers {
            let ns = measure(&rows, read);
            if round > 0 {
                println!("{round} {name} {ns:.2} ns/record");
            }
        }
        readers.rotate_left(1);
    }
}
