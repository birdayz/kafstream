use kafka_protocol::messages::{JoinGroupRequest, ProduceRequest};
use tokio::io::duplex;
use tokio::time::timeout;

use super::*;

#[tokio::test(start_paused = true)]
async fn a_refusal_crosses_the_link() {
    let api = ApiKey::JoinGroup;
    let fault = Fault {
        at: 0,
        what: What::Request(Rule {
            client: None,
            api: Some(api as i16),
            which: Which::Nth(1),
            happens: Happens::Refuse(ResponseError::UnknownMemberId.code()),
        }),
    };
    let (mut client, requests) = duplex(1024);
    let (mut replies, answers) = duplex(1024);
    let (_broker, to_broker) = duplex(1024);
    let (_silent, from_broker) = duplex(1024);
    let link = Link {
        requests,
        answers,
        to_broker: Box::new(to_broker),
        from_broker: Box::new(from_broker),
        faults: Arc::new(Faults::new(0, &[fault], |_| {}, |_, _| {})),
        client: 0,
        addr: String::new(),
    };
    let head = Frame {
        api,
        version: 9,
        id: 1,
        client: None,
    };
    let frame = head
        .encode_request(&JoinGroupRequest::default().into())
        .unwrap();
    let start = Instant::now();
    write_frame(&mut client, &frame).await.unwrap();
    tokio::select! {
        answer = read_frame(&mut replies) => assert!(head.answer(answer.unwrap()).is_ok()),
        _ = link.run() => panic!("the link closed"),
    }
    assert!(start.elapsed() > Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn a_throttled_version_refusal_keeps_its_v0_body() {
    use kafka_protocol::messages::{
        ApiVersionsRequest, ApiVersionsResponse, api_versions_response::ApiVersion,
    };

    let api = ApiKey::ApiVersions;
    let fault = Fault {
        at: 0,
        what: What::Request(Rule {
            client: None,
            api: Some(api as i16),
            which: Which::Nth(1),
            happens: Happens::Throttle(100),
        }),
    };
    let (mut client, requests) = duplex(1024);
    let (mut replies, answers) = duplex(1024);
    let (mut broker, to_broker) = duplex(1024);
    let (mut server, from_broker) = duplex(1024);
    let link = Link {
        requests,
        answers,
        to_broker: Box::new(to_broker),
        from_broker: Box::new(from_broker),
        faults: Arc::new(Faults::new(0, &[fault], |_| {}, |_, _| {})),
        client: 0,
        addr: String::new(),
    };
    let exchange = async {
        let mut head = Frame {
            api,
            version: 5,
            id: 1,
            client: None,
        };
        let request = ApiVersionsRequest::default().into();
        let probe = head.encode_request(&request).unwrap();
        write_frame(&mut client, &probe).await.unwrap();
        assert_eq!(read_frame(&mut broker).await.unwrap(), probe);
        let range = ApiVersion::default()
            .with_api_key(api as i16)
            .with_max_version(4);
        let refusal = ApiVersionsResponse::default()
            .with_error_code(ResponseError::UnsupportedVersion.code())
            .with_api_keys(vec![range]);
        head.version = 0;
        let answer = head.encode_answer(&refusal.into()).unwrap();
        let start = Instant::now();
        write_frame(&mut server, &answer).await.unwrap();
        assert_eq!(read_frame(&mut replies).await.unwrap(), answer);
        assert_eq!(start.elapsed(), Duration::ZERO);
        head.version = 4;
        head.id += 1;
        let retry = head.encode_request(&request).unwrap();
        write_frame(&mut client, &retry).await.unwrap();
        assert_eq!(read_frame(&mut broker).await.unwrap(), retry);
        assert_eq!(start.elapsed(), Duration::from_millis(100));
    };
    tokio::select! {
        result = link.run() => panic!("the link closed: {result:?}"),
        () = exchange => {}
    }
}

#[tokio::test(start_paused = true)]
async fn unacknowledged_faults() {
    let error = ResponseError::NotLeaderOrFollower.code();
    for (happens, forwarded) in [
        (Happens::Late(10), true),
        (Happens::Refuse(error), false),
        (Happens::Fail(error, None), true),
    ] {
        let request = ProduceRequest::default().with_acks(0);
        silent_broker(ApiKey::Produce, request.into(), happens, forwarded).await;
    }
}

#[tokio::test(start_paused = true)]
async fn late_join_closes_before_a_reply() {
    silent_broker(
        ApiKey::JoinGroup,
        JoinGroupRequest::default().into(),
        Happens::Late(10),
        true,
    )
    .await;
}

async fn silent_broker(api: ApiKey, request: RequestKind, happens: Happens, forwarded: bool) {
    let fault = Fault {
        at: 0,
        what: What::Request(Rule {
            client: None,
            api: Some(api as i16),
            which: Which::Nth(1),
            happens,
        }),
    };
    let (mut client, requests) = duplex(1024);
    let (mut replies, answers) = duplex(1024);
    let (mut broker, to_broker) = duplex(1024);
    // The broker keeps the connection open and sends no reply.
    let (_silent, from_broker) = duplex(1024);
    let link = Link {
        requests,
        answers,
        to_broker: Box::new(to_broker),
        from_broker: Box::new(from_broker),
        faults: Arc::new(Faults::new(0, &[fault], |_| {}, |_, _| {})),
        client: 0,
        addr: String::new(),
    };
    let head = Frame {
        api,
        version: 9,
        id: 1,
        client: None,
    };
    let frame = head.encode_request(&request).unwrap();
    write_frame(&mut client, &frame).await.unwrap();
    let check = async {
        let _ = link.run().await;
        assert_eq!(replies.read(&mut [0]).await.unwrap(), 0);
        if forwarded {
            assert_eq!(read_frame(&mut broker).await.unwrap(), frame);
        }
        assert_eq!(broker.read(&mut [0]).await.unwrap(), 0);
    };
    timeout(Duration::from_secs(1), check)
        .await
        .unwrap_or_else(|_| panic!("{happens:?} kept the connection open"));
}
