//! What people do on a website, in windows of every kind.
//!
//! Without arguments it shows what comes out for a few views, and needs nothing else. With arguments it runs for real,
//! and reads JSON such as `{"user": "ann", "page": "/", "millis": 1200}` from the topic `views`:
//!
//! ```sh
//! cargo run -p kafstream --example page_views -- localhost:9092 s3://bucket/state
//! ```

use std::time::Duration;

use kafstream::aggregate::{avg, max};
use kafstream::{
    App, Calendar, Config, Json, Session, Topic, Topology, Tumbling, Windowed, testing::TestDriver,
};
use serde::{Deserialize, Serialize};

/// The time of the record in Kafka is that of the view.
#[derive(Json, Serialize, Deserialize, Clone)]
struct View {
    user: String,
    page: String,
    /// Until the page was there.
    millis: u32,
}

#[derive(Json, Serialize, Deserialize, Clone, Default, Debug, PartialEq)]
struct Visit {
    /// From the first page to the last one.
    pages: Vec<String>,
}

const VIEWS: Topic<(), View> = Topic::new("views");
const PER_MINUTE: Topic<Windowed<String>, u64> = Topic::new("views-per-minute");
const PEAKS: Topic<Windowed<String>, u64> = Topic::new("busiest-minutes");
const SPEED: Topic<Windowed<String>, f64> = Topic::new("speed-per-day");
const VISITS: Topic<Windowed<String>, Visit> = Topic::new("visits");

fn topology() -> Topology {
    let t = Topology::new("page-views");
    let views = t.stream(VIEWS);

    // A dashboard wants to see the counters grow, and records that come late. So it gets the table.
    let by_page = views.clone().repartition_by("by-page", |v| v.page.clone());
    let minutes = by_page
        .clone()
        .window(Tumbling::new(Duration::from_mins(1)))
        .count("minutes");
    minutes.to(PER_MINUTE);

    // The busiest minute of each hour. It needs one final number for each minute, so it gets `closed`.
    minutes
        .closed()
        .without_window()
        .window(Tumbling::new(Duration::from_hours(1)))
        .aggregate_with("peaks", max(|views: &u64| *views))
        .closed_after(Duration::ZERO)
        .to(PEAKS);

    // Days begin at midnight in Berlin, also when the clocks change.
    by_page
        .window(Calendar::daily("Europe/Berlin"))
        .aggregate_with("speed", avg(|v: &View| f64::from(v.millis)))
        .to(SPEED);

    // A visit is over when nothing has happened for 30 minutes.
    views
        .repartition_by("by-user", |v| v.user.clone())
        .window(Session::new(Duration::from_mins(30)))
        .aggregate(
            "visits",
            |visit: &mut Visit, view| visit.pages.push(view.page),
            |visit, later| visit.pages.extend(later.pages),
        )
        .closed()
        .to(VISITS);
    t
}

fn show<V: std::fmt::Debug>(title: &str, all: Vec<(Windowed<String>, V)>) {
    println!("{title}");
    for (window, value) in all {
        let time = |t: kafstream::Timestamp| {
            let t = jiff::Timestamp::from_millisecond(t.as_millis()).expect("a time");
            t.strftime("%d %b %H:%M").to_string()
        };
        let (start, end) = (time(window.start()), time(window.end()));
        println!("  {start} - {end}  {:6} {value:?}", window.key());
    }
}

/// All results of one morning.
fn demo() -> TestDriver {
    let morning = jiff::Timestamp::from_second(1_767_600_000).expect("5 January 2026, 08:00 UTC");
    let mut app = TestDriver::at(
        topology(),
        kafstream::Timestamp::from_millis(morning.as_millisecond()),
    );
    let views = [
        (0, "ann", "/"),
        (10, "bob", "/"),
        (15, "ann", "/shoes"),
        (120, "cid", "/"),
        (125, "ann", "/"),
        // Much later, this is a new visit.
        (5400, "ann", "/shoes"),
    ];
    let mut now = 0;
    for (second, user, page) in views {
        app.advance(Duration::from_secs(second - now));
        now = second;
        let millis = if page == "/" { 80 } else { 210 };
        let view = View {
            user: user.into(),
            page: page.into(),
            millis,
        };
        app.send(VIEWS, (), view);
    }
    app.advance(Duration::from_hours(3));
    app.advance(Duration::from_hours(3));
    app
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
    show("views per minute", app.received(PER_MINUTE));
    show("busiest minute of the hour", app.received(PEAKS));
    show("milliseconds until a page is there", app.received(SPEED));
    show("visits", app.received(VISITS));
    Ok(())
}

#[test]
fn each_kind_of_window() {
    let mut app = demo();
    let peaks = app.received(PEAKS);
    let peaks: Vec<_> = peaks.iter().map(|(w, n)| (w.key().as_str(), *n)).collect();
    assert_eq!(peaks, [("/", 2), ("/shoes", 1), ("/shoes", 1)]);
    let visits = app.received(VISITS);
    let ann = visits.iter().filter(|(w, _)| w.key() == "ann");
    let ann: Vec<_> = ann.map(|(_, v)| v.pages.join(" ")).collect();
    assert_eq!(ann, ["/ /shoes /", "/shoes"]);
    let speed = app.received(SPEED);
    let shoes = speed.iter().filter(|(w, _)| w.key() == "/shoes");
    assert_eq!(shoes.last().unwrap().1, 210.0);
}
