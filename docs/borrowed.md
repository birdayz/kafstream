# Reading Protobuf fields without copying them

A topic names the message, not its reader. With Buffa's generated views, `stream` lends you
fields from the current record. For example, `google.protobuf.Any` has a type URL and a byte
payload. To report the size of each matching payload you need neither an owned `String` nor a
`Vec<u8>`.

```rust
use buffa_types::Any;
use kafstream::{Topic, Topology};

const EVENTS: Topic<String, Any> = Topic::new("events");
const SIZES: Topic<String, u64> = Topic::new("sizes");

let t = Topology::new("sizes");
t.stream(EVENTS)
    .filter(|e| e.type_url.starts_with("shop/"))
    .map(|e| e.value.len() as u64)
    .to(SIZES);
```

The filter reads a `&str`, and the projection reads a `&[u8]`. Both are valid for this record
only. To send the name instead, use `.map(|e| e.type_url.to_owned())`. If you need the whole
owned message or generated it without views, use `t.stream(EVENTS.owned())`. For example,
`.map(|e: Any| e.type_url)` can then move the string. Neither choice changes the wire format.
A Prost producer can write the same topic. A stream declared with `prost_types::Any` reads
owned messages by default.

Buffa works for stream inputs, including custom processor inputs, plain stream-table joins and
ordinary topic output. Processor **state** (`process`, `State` and `Map`), window state, `near`
stream-stream joins, `group_by` and external sinks still require a default `Value` such as
Prost, a primitive or a JSON type. [`wait_on_miss`](spec/07-joins.md#wait-on-a-miss) requires
owned values with the default codec on both sides. Owning a Buffa message does not change its codec.

`dedupe_by` needs to keep the value while it checks the ID store. It materializes the
message automatically, so both the ID selector and the next step see the owned type.

## Stateful processing

For a running byte count per key, replace the pipeline above with a synchronous `process`.
Only the counter goes into state. `r.value` is the message view; its `value` is the payload.

```rust
use kafstream::State;

t.stream(EVENTS)
    .process("bytes", |sum: &mut State<u64>, r, cx| {
        let bytes: &[u8] = r.value.value;
        let total = sum.get_or_insert_default();
        *total += bytes.len() as u64;
        cx.send(*total);
        Ok(())
    })
    .to(SIZES);
```

For a separate count per type URL within each key, use a `Processor`. The map lookup can
wait for state. The payload stays borrowed across that wait; only the map key needs a string.

```rust
use kafstream::{Context, Map, Processor, Record, Result, Stores};

#[derive(Stores)]
struct Counts {
    bytes: Map<String, u64>,
}

struct ByType;

impl Processor for ByType {
    type Key = String;
    type In<'a> = <Any as buffa::HasMessageView>::View<'a>;
    type Out = u64;
    type State = Counts;

    async fn process(
        &self,
        counts: &mut Counts,
        r: Record<String, Self::In<'_>>,
        cx: &mut Context<'_, u64>,
    ) -> Result<()> {
        let name = r.value.type_url.to_owned();
        let payload: &[u8] = r.value.value;
        let previous = counts.bytes.get(&name).await.copied().unwrap_or_default();
        let total = previous + payload.len() as u64;
        counts.bytes.put(&name, total);
        cx.send(total).await;
        Ok(())
    }
}

t.stream(EVENTS).process_with(ByType).to(SIZES);
```

`In<'a>` describes the input for each call. An owned processor can use `type In<'a> = Any;`
with `EVENTS.owned()`. In either case, state and output must outlive the call. See the
[TestDriver examples](../crates/kafstream/tests/borrowed.rs) for a processor that suspends
before using both fields, a second branch, and malformed input sent to dead letters.
