//! What we assume about object storage (V-A5 in `docs/spec/12-correctness.md`), tested against a real one.
//! Needs the stack in `dev/`: `. dev/env.sh`, then run with `--ignored`.

use kafstream::layout::open_store;
use slatedb::object_store::{
    Error, ObjectStoreExt, PutMode, PutOptions, UpdateVersion, path::Path,
};

fn mode(mode: PutMode) -> PutOptions {
    PutOptions {
        mode,
        ..Default::default()
    }
}

#[tokio::test]
#[ignore = "needs the dev stack"]
async fn conditional_writes_have_one_winner() {
    let store = open_store("s3://state").unwrap();
    let id = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let path = Path::from(format!("assumptions/{id}"));
    // The contents have to differ: S3 compares hashes of them, so writing the same again is not a change.
    let writes = |what: &'static str, how: PutMode| {
        let (store, path) = (&store, &path);
        let write =
            move |i: usize| store.put_opts(path, format!("{what}{i}").into(), mode(how.clone()));
        futures::future::join_all((0..16).map(write))
    };
    let created = writes("created", PutMode::Create).await;
    assert_eq!(created.iter().filter(|r| r.is_ok()).count(), 1);
    for r in created.iter().filter_map(|r| r.as_ref().err()) {
        assert!(matches!(r, Error::AlreadyExists { .. }), "{r:?}");
    }
    let meta = store.get(&path).await.unwrap().meta;
    let version = UpdateVersion {
        e_tag: meta.e_tag,
        version: meta.version,
    };
    let updated = writes("updated", PutMode::Update(version)).await;
    assert_eq!(updated.iter().filter(|r| r.is_ok()).count(), 1);
    for r in updated.iter().filter_map(|r| r.as_ref().err()) {
        assert!(matches!(r, Error::Precondition { .. }), "{r:?}");
    }
    // The winner can be read right away.
    let winner = updated.iter().position(|r| r.is_ok()).unwrap();
    let read = store.get(&path).await.unwrap().bytes().await.unwrap();
    assert_eq!(read, format!("updated{winner}"));
    store.delete(&path).await.unwrap();
}
