//! Only isolated workspaces, a fake push hook, and an empty subscription table.
use super::*;
use peerswarm::{db, storage::evaluate};
use serde_json::{json, Value};

const KEY: &str = "storage_alerts_v1";

#[test]
fn storage_push_lifecycle() {
    in_own_process("storage::storage_push_lifecycle", || {
        let (_tmp, mut ws, conn) = workspace();
        ws.config.alerts.storage.enabled = true;
        let ext = ws.repo_root.join("samples.db");
        ws.config.telemetry.external_gpu_db = Some(ext.display().to_string());
        ws.config.alerts.storage.mount_gib.insert(
            "worker".into(),
            std::collections::BTreeMap::from([("/data".into(), 500)]),
        );
        let external = rusqlite::Connection::open(ext).unwrap();
        external.execute_batch("CREATE TABLE disk_samples(ts INTEGER,host TEXT,path TEXT,available REAL,total REAL)").unwrap();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let out = captured.clone();
        let hook = push::install_test_push_hook(move |p| {
            out.lock().unwrap().push(p);
            Ok(())
        });
        let start = chrono::Utc::now().timestamp_millis() - 60_000;
        let pass = |i: i64, free: i64| {
            external
                .execute(
                    "INSERT INTO disk_samples VALUES(?1,'worker','/data',?2,1000)",
                    [start + i * 1000, free],
                )
                .unwrap();
            // Force another pass without sleeping or changing the observed time.
            let db = db::open_existing_workspace_db(&ws).unwrap();
            db.execute(
                "UPDATE schema_meta SET value=json_set(value,'$.updated',null) WHERE key=?1",
                [KEY],
            )
            .unwrap();
            evaluate(&ws, &db).unwrap();
        };
        pass(1, 499);
        pass(1, 499);
        assert!(captured.lock().unwrap().is_empty());
        external
            .execute("ALTER TABLE disk_samples RENAME TO unavailable", [])
            .unwrap();
        conn.execute(
            "UPDATE schema_meta SET value=json_set(value,'$.updated',null) WHERE key=?1",
            [KEY],
        )
        .unwrap();
        evaluate(&ws, &conn).unwrap();
        let held: Value = serde_json::from_str(&db::get_meta(&conn, KEY).unwrap()).unwrap();
        assert_eq!(held["mounts"][0]["candidate"], true);
        assert!(held["last_error"].is_number());
        external
            .execute("ALTER TABLE unavailable RENAME TO disk_samples", [])
            .unwrap();
        pass(2, 498);
        let ack = "storage_alerts_v1:worker:/data";
        let low = db::get_meta(&conn, ack).expect("successful push acknowledged");
        pass(3, 497);
        let state: Value = serde_json::from_str(&db::get_meta(&conn, KEY).unwrap()).unwrap();
        assert!(state["mounts"][0]["pending"].is_null());
        pass(4, 501);
        pass(5, 502);
        let recovery = db::get_meta(&conn, ack).unwrap();
        assert!(recovery.parse::<i64>().unwrap() > low.parse::<i64>().unwrap());
        let sent = captured.lock().unwrap();
        assert_eq!(sent.len(), 2);
        assert!(sent[0].tag.starts_with("peerswarm-storage-"));
        assert_eq!(sent[0].title, "Storage low");
        assert_eq!(sent[1].title, "Storage recovered");
        drop(sent);
        drop(hook);
        assert!(push::list_subscriptions(&conn).unwrap().is_empty());
        // A fresh incident with zero devices is terminal. The real async
        // sender exits before network I/O and its completion records the ack.
        db::delete_meta(&conn, KEY).unwrap();
        db::delete_meta(&conn, ack).unwrap();
        pass(6, 480);
        pass(7, 470);
        let deadline = Instant::now() + Duration::from_secs(5);
        while db::get_meta(&conn, ack).is_none() {
            assert!(
                Instant::now() < deadline,
                "no-device attempt not acknowledged"
            );
            thread::sleep(Duration::from_millis(20));
        }
    });
}

#[test]
fn storage_http_auth_schema_and_corruption() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    for enabled in [false, true] {
        let (_tmp, mut ws, conn) = workspace();
        ws.config.alerts.storage.enabled = enabled;
        ws.config.alerts.storage.mount_gib.insert(
            "worker".into(),
            std::collections::BTreeMap::from([("/data".into(), 500)]),
        );
        let tok = push::ensure_operator_keys(&ws).unwrap().operator_token;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let done = stop.clone();
        let server = thread::spawn(move || {
            server::serve_listener(listener, ws, done, Arc::new(AtomicU64::new(1)))
        });
        let get = |token: &str| {
            let mut s = TcpStream::connect(addr).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            write!(s,"GET /api/storage-alerts HTTP/1.1\r\nHost: {addr}\r\nX-Operator-Token: {token}\r\n\r\n").unwrap();
            let mut response = String::new();
            s.read_to_string(&mut response).unwrap();
            let (head, body) = response.split_once("\r\n\r\n").unwrap();
            (
                head.to_owned(),
                serde_json::from_str::<Value>(body).unwrap_or_default(),
            )
        };
        assert!(get("").0.starts_with("HTTP/1.1 401"));
        let (head, body) = get(&tok);
        assert!(head.starts_with("HTTP/1.1 200"), "{head}");
        assert_eq!(body["enabled"], enabled);
        assert!(body["updated_at"].is_null());
        if enabled {
            let row = body["mounts"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["host"] == "worker" && r["mount"] == "/data")
                .unwrap();
            assert_eq!(
                row,
                &json!({"host":"worker","mount":"/data","threshold_bytes":500u64<<30,"free_bytes":null,"state":"unknown","observed_at":null,"since":null,"reasons":[],"metadata_percent":null,"metadata_threshold_percent":null,"unallocated_bytes":null,"unallocated_threshold_bytes":null})
            );
            db::set_meta(&conn, KEY, "not-json").unwrap();
            assert!(get(&tok).0.starts_with("HTTP/1.1 500"));
        } else {
            assert_eq!(body["mounts"], json!([]));
        }
        stop.store(true, Ordering::Relaxed);
        server.join().unwrap().unwrap();
    }
}
