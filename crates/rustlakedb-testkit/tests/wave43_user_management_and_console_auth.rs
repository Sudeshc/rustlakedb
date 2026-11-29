// Copyright (C) 2026 Sudeshc
// SPDX-License-Identifier: GPL-3.0-or-later

use rustlakedb_catalog::InMemoryRaftCatalog;
use rustlakedb_coordinator::admin::ControlPlaneServer;
use rustlakedb_coordinator::Coordinator;
use rustlakedb_planner::PlannerConfig;
use rustlakedb_protocol::ShuffleMode;
use rustlakedb_shuffle::{HybridShuffleManager, ShuffleTransport};
use rustlakedb_storage::IcebergObjectStore;
use rustlakedb_testkit::{PgTestClient, TestCluster};
use rustlakedb_worker::WorkerNode;
use serde_json::{json, Value};
use std::sync::Arc;

async fn setup_auth_control_plane() -> (tempfile::TempDir, Arc<Coordinator>, String) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(InMemoryRaftCatalog::new());
    let store = Arc::new(IcebergObjectStore::in_memory());
    let shuffle: Arc<dyn ShuffleTransport> =
        Arc::new(HybridShuffleManager::new(dir.path().to_path_buf()).unwrap());
    let w1 = Arc::new(WorkerNode::new(
        "worker-1",
        catalog.clone(),
        shuffle.clone(),
        store.clone(),
    ));
    let coord = Arc::new(Coordinator::new(
        catalog,
        store,
        shuffle,
        vec![w1],
        PlannerConfig::default(),
    ));
    let server = ControlPlaneServer::bind("127.0.0.1:0", coord.clone())
        .await
        .unwrap();
    let addr = server.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(40)).await;
    (dir, coord, format!("http://{addr}"))
}

#[tokio::test]
async fn wave43_create_system_and_db_users_login_jwt_rbac_and_console_ui() {
    let (_dir, _coord, base) = setup_auth_control_plane().await;
    let client = reqwest::Client::new();

    // 1. Seed a table and create both a SYSTEM Admin and a DATABASE User via SQL DDL
    for sql in [
        "CREATE TABLE ledger (id BIGINT, amount DOUBLE)",
        "INSERT INTO ledger VALUES (1, 100.0), (2, 250.0)",
        "CREATE USER ops_alice WITH PASSWORD 'SysPass!2026' ROLE SECURITYADMIN TYPE SYSTEM",
        "CREATE USER db_bob WITH PASSWORD 'DbPass!2026' ROLE finance_reader TYPE DATABASE",
    ] {
        let r = client
            .post(format!("{base}/v1/sql"))
            .json(&json!({ "sql": sql, "user": "postgres" }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200, "SQL failed: {sql}");
    }

    // 2. Verify `/v1/governance/users` & `system.users` list users with ZERO secret leakage!
    let users_resp: Value = client
        .get(format!("{base}/v1/governance/users"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(users_resp["count"].as_u64(), Some(2));
    let raw_users_json = serde_json::to_string(&users_resp).unwrap();
    assert!(!raw_users_json.contains("SysPass!2026"));
    assert!(!raw_users_json.contains("stored_key"));
    assert!(!raw_users_json.contains("server_key"));
    assert!(!raw_users_json.contains("salt_b64"));

    // 3. `/v1/auth/login`: wrong password rejected with 401; valid credentials issue signed JWTs
    let bad_login = client
        .post(format!("{base}/v1/auth/login"))
        .json(&json!({ "username": "ops_alice", "password": "wrong" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_login.status(), 401);

    let alice_login: Value = client
        .post(format!("{base}/v1/auth/login"))
        .json(&json!({ "username": "ops_alice", "password": "SysPass!2026" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(alice_login["is_security_admin"].as_bool(), Some(true));
    assert_eq!(alice_login["account_type"].as_str(), Some("SYSTEM"));
    let alice_jwt = alice_login["token"].as_str().unwrap().to_string();

    let bob_login: Value = client
        .post(format!("{base}/v1/auth/login"))
        .json(&json!({ "username": "db_bob", "password": "DbPass!2026" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bob_login["is_security_admin"].as_bool(), Some(false));
    assert_eq!(bob_login["account_type"].as_str(), Some("DATABASE"));
    let bob_jwt = bob_login["token"].as_str().unwrap().to_string();

    // 4. db_bob CANNOT read `ledger` before grant AND CANNOT run `CREATE USER` (42501)
    let bob_pre = client
        .post(format!("{base}/v1/sql"))
        .bearer_auth(&bob_jwt)
        .json(&json!({ "sql": "SELECT * FROM ledger" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bob_pre.status(), 400);

    let bob_admin_try = client
        .post(format!("{base}/v1/sql"))
        .bearer_auth(&bob_jwt)
        .json(&json!({ "sql": "CREATE USER rogue WITH PASSWORD 'x' TYPE SYSTEM" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bob_admin_try.status(), 400);

    // 5. ops_alice (SYSTEM Admin JWT) grants SELECT on `ledger` to `finance_reader` -> db_bob succeeds!
    let alice_grant = client
        .post(format!("{base}/v1/sql"))
        .bearer_auth(&alice_jwt)
        .json(&json!({ "sql": "GRANT SELECT ON ledger TO finance_reader" }))
        .send()
        .await
        .unwrap();
    assert_eq!(alice_grant.status(), 200);

    let bob_ok: Value = client
        .post(format!("{base}/v1/sql"))
        .bearer_auth(&bob_jwt)
        .json(&json!({ "sql": "SELECT * FROM ledger" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bob_ok["row_count"].as_u64(), Some(2));

    // 6. Disable, rotate password, re-enable, and drop user lifecycle
    let dis = client
        .post(format!("{base}/v1/sql"))
        .bearer_auth(&alice_jwt)
        .json(&json!({ "sql": "ALTER USER db_bob DISABLE" }))
        .send()
        .await
        .unwrap();
    assert_eq!(dis.status(), 200);

    let bob_disabled_login = client
        .post(format!("{base}/v1/auth/login"))
        .json(&json!({ "username": "db_bob", "password": "DbPass!2026" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bob_disabled_login.status(), 401);

    let rot = client
        .post(format!("{base}/v1/sql"))
        .bearer_auth(&alice_jwt)
        .json(&json!({ "sql": "ALTER USER db_bob WITH PASSWORD 'NewPass!2026' ENABLE" }))
        .send()
        .await
        .unwrap();
    assert_eq!(rot.status(), 200);

    let bob_old_pw = client
        .post(format!("{base}/v1/auth/login"))
        .json(&json!({ "username": "db_bob", "password": "DbPass!2026" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bob_old_pw.status(), 401);

    let bob_new_pw = client
        .post(format!("{base}/v1/auth/login"))
        .json(&json!({ "username": "db_bob", "password": "NewPass!2026" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bob_new_pw.status(), 200);

    let drop_u = client
        .post(format!("{base}/v1/sql"))
        .bearer_auth(&alice_jwt)
        .json(&json!({ "sql": "DROP USER db_bob" }))
        .send()
        .await
        .unwrap();
    assert_eq!(drop_u.status(), 200);

    // 7. Verify Unified Console HTML exposes interactive User/Role/Grant/RLS forms & Sign-In!
    let ui_html = client
        .get(format!("{base}/"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for needle in [
        "consoleLogin()",
        "/v1/auth/login",
        "gtab-users",
        "createUserUi()",
        "createRoleUi()",
        "grantPrivUi(",
        "createRlsUi()",
    ] {
        assert!(ui_html.contains(needle), "Console missing '{needle}'");
    }
}

#[tokio::test]
async fn wave43_pgwire_scram_sha256_against_raft_persisted_user() {
    let cluster = TestCluster::start(2, ShuffleMode::Staged).unwrap();
    cluster
        .sql("CREATE TABLE pg_sales (id BIGINT, total DOUBLE)")
        .await
        .unwrap();
    cluster
        .sql("INSERT INTO pg_sales VALUES (1, 42.5), (2, 57.5)")
        .await
        .unwrap();
    cluster
        .sql("CREATE USER pg_analyst WITH PASSWORD 'PgSecret!42' ROLE analyst TYPE DATABASE")
        .await
        .unwrap();
    cluster
        .sql("GRANT SELECT ON pg_sales TO analyst")
        .await
        .unwrap();

    // Start PGWire in default Trust mode (no static env password) -> Raft user STILL enforces SCRAM-SHA-256!
    let pg_addr = cluster.start_pg_gateway().await.unwrap();

    // Wrong password rejected with SQLSTATE 28P01
    let bad = PgTestClient::connect_scram(pg_addr, "pg_analyst", "wrong-pw", "rustlakedb")
        .await
        .err()
        .expect("wrong password on Raft user must fail SCRAM-SHA-256");
    assert!(bad.to_string().contains("28P01"));

    // Valid password authenticates via RFC 5802 SCRAM-SHA-256 against Raft stored_key/server_key & runs SQL
    let mut pg = PgTestClient::connect_scram(pg_addr, "pg_analyst", "PgSecret!42", "rustlakedb")
        .await
        .unwrap();
    let res = pg.query("SELECT COUNT(*) AS cnt FROM pg_sales").await.unwrap();
    assert_eq!(res.rows[0][0].as_deref(), Some("2"));

    // Disabling user immediately blocks subsequent PGWire connections with 28P01
    cluster.sql("ALTER USER pg_analyst DISABLE").await.unwrap();
    let disabled = PgTestClient::connect_scram(pg_addr, "pg_analyst", "PgSecret!42", "rustlakedb")
        .await
        .err()
        .expect("disabled Raft user must be rejected on PGWire");
    assert!(disabled.to_string().contains("28P01"));
}
