//! Encrypted connections (O-40).

use kafstream::{Result, Tls};
use kafstream_postgres::{Postgres, PostgresSink};
use testcontainers_modules::postgres::Postgres as Image;
use testcontainers_modules::testcontainers::ImageExt;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

/// Without TLS, the server does not let anybody in.
fn script(certificate: &str, key: &str) -> String {
    format!(
        "cat > $PGDATA/server.crt <<'EOF'\n{certificate}\nEOF\n\
         cat > $PGDATA/server.key <<'EOF'\n{key}\nEOF\n\
         chmod 600 $PGDATA/server.key\n\
         echo 'ssl = on' >> $PGDATA/postgresql.conf\n\
         sed -i 's/^host all all all/hostssl all all all/' $PGDATA/pg_hba.conf\n"
    )
}

async fn open(db: Result<Postgres>) -> Result<PostgresSink<String, i64>> {
    db?.with("totals", |_, _| Box::pin(async { Ok(()) })).await
}

#[tokio::test]
async fn connections_are_encrypted_and_the_server_is_checked() -> Result<()> {
    let own = rcgen::generate_simple_self_signed(["localhost".into()])?;
    let script = script(&own.cert.pem(), &own.signing_key.serialize_pem());
    let pg = Image::default()
        .with_tag("17-alpine")
        .with_copy_to("/docker-entrypoint-initdb.d/tls.sh", script.into_bytes())
        .start()
        .await?;
    let port = pg.get_host_port_ipv4(5432).await?;
    let url = |host: &str| format!("postgres://postgres:postgres@{host}:{port}/postgres");
    let tls = Tls::with_ca(own.cert.pem().as_bytes())?;

    open(Postgres::with_tls(&url("localhost"), "test", &tls)).await?;

    // The certificate is for another name, or from somebody that we do not trust.
    let refused = |e: Option<kafstream::Error>| {
        let e = format!("{:#}", e.expect("it must not connect"));
        assert!(e.contains("certificate"), "{e}");
    };
    refused(
        open(Postgres::with_tls(&url("127.0.0.1"), "test", &tls))
            .await
            .err(),
    );
    for mode in ["", "?sslmode=require", "?sslmode=verify-full"] {
        let url = url("localhost") + mode;
        refused(open(Postgres::new(&url, "test")).await.err());
    }
    let plain = url("localhost") + "?sslmode=disable";
    let e = open(Postgres::new(&plain, "test")).await.err().unwrap();
    assert!(format!("{e:?}").contains("pg_hba.conf"), "{e:?}");
    Ok(())
}
