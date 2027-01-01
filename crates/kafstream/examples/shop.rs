//! Orders, customers and payments: joins of every kind, and a table in groups.
//!
//! Without arguments it shows what comes out for a few records, and needs nothing else. With arguments it runs for real:
//!
//! ```sh
//! cargo run -p kafstream --example shop -- localhost:9092 s3://bucket/state
//! ```

use std::time::Duration;

use kafstream::testing::TestDriver;
use kafstream::{App, Config, Json, Topic, Topology};
use serde::{Deserialize, Serialize};

#[derive(Json, Serialize, Deserialize, Clone)]
struct Customer {
    name: String,
}

#[derive(Json, Serialize, Deserialize, Clone)]
struct Address {
    city: String,
}

#[derive(Json, Serialize, Deserialize, Clone)]
struct Order {
    customer: u64,
    item: String,
}

#[derive(Json, Serialize, Deserialize, Clone)]
struct Payment {
    cents: u64,
}

/// The key is the number of the customer.
const CUSTOMERS: Topic<u64, Customer> = Topic::new("customers");
const ADDRESSES: Topic<u64, Address> = Topic::new("addresses");
/// The key is the number of the order.
const ORDERS: Topic<String, Order> = Topic::new("orders");
const PAYMENTS: Topic<String, Payment> = Topic::new("payments");

const PER_CITY: Topic<String, u64> = Topic::new("customers-per-city");
const PROFILES: Topic<u64, String> = Topic::new("profiles");
const LABELS: Topic<u64, String> = Topic::new("labels");
const REMINDERS: Topic<String, String> = Topic::new("reminders");

fn topology() -> Topology {
    let t = Topology::new("shop");

    // Table with table: always up to date, whichever side changes.
    let customers = t.table("customers", CUSTOMERS);
    let addresses = t.table("addresses", ADDRESSES);
    let profiles = customers.left_join(&addresses, |customer, address| {
        let city = address.map_or("an unknown place", |a| &a.city);
        format!("{} from {city}", customer.name)
    });
    profiles.to(PROFILES);

    // A table in groups: who moves is taken out of the old city.
    addresses
        .group_by("by-city", |_customer, address| address.city.clone())
        .count("per-city")
        .to(PER_CITY);

    // Stream with table: each order gets the profile as it was at that time.
    let orders = t.stream(ORDERS);
    orders
        .clone()
        .repartition_by("by-customer", |order| order.customer)
        .join(&profiles, |order, profile| {
            format!("{} for {profile}", order.item)
        })
        .to(LABELS);

    // Stream with stream: orders that nobody has paid within half an hour.
    orders
        .near(t.stream(PAYMENTS), Duration::from_mins(30))
        .left_join("paid", |order, payment| match payment {
            Some(_) => None,
            None => Some(format!("please pay for the {}", order.item)),
        })
        .filter_map(|reminder| reminder)
        .to(REMINDERS);
    t
}

fn demo() -> TestDriver {
    let mut app = TestDriver::new(topology());
    let customer = |name: &str| Customer { name: name.into() };
    let address = |city: &str| Address { city: city.into() };
    let order = |customer, item: &str| Order {
        customer,
        item: item.into(),
    };
    app.send(CUSTOMERS, 1u64, customer("ann"));
    app.send(CUSTOMERS, 2u64, customer("bob"));
    app.send(ADDRESSES, 1u64, address("Paris"));
    app.send(ORDERS, "A-1", order(1, "shoes"));
    app.advance(Duration::from_mins(5));
    // She moves, but the shoes are on their way.
    app.send(ADDRESSES, 1u64, address("Rome"));
    app.send(PAYMENTS, "A-1", Payment { cents: 5000 });
    app.send(ORDERS, "A-2", order(1, "hat"));
    app.send(ORDERS, "A-3", order(2, "book"));
    app.send(PAYMENTS, "A-3", Payment { cents: 1200 });
    app.advance(Duration::from_hours(1));
    app
}

fn show<K: std::fmt::Display>(title: &str, all: Vec<(K, String)>) {
    println!("{title}");
    for (key, value) in all {
        println!("  {key:4} {value}");
    }
}

#[tokio::main]
async fn main() -> kafstream::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if let [brokers, state] = &args[..] {
        return App::new(topology(), Config::new(brokers, state))
            .run()
            .await;
    }
    let mut app = demo();
    show("profiles", app.received(PROFILES));
    show("labels", app.received(LABELS));
    show("reminders", app.received(REMINDERS));
    println!("customers per city: {:?}", app.table(PER_CITY));
    Ok(())
}

#[test]
fn each_kind_of_join() {
    let mut app = demo();
    let labels: Vec<_> = app.received(LABELS).into_iter().map(|(_, v)| v).collect();
    let want = [
        "shoes for ann from Paris",
        "hat for ann from Rome",
        "book for bob from an unknown place",
    ];
    assert_eq!(labels, want);
    let reminders = app.received(REMINDERS);
    assert_eq!(
        reminders,
        [("A-2".to_string(), "please pay for the hat".to_string())]
    );
    assert_eq!(app.table(PER_CITY), [("Rome".to_string(), 1)].into());
    let profiles = app.received(PROFILES);
    assert_eq!(profiles.last().unwrap().1, "ann from Rome");
}
