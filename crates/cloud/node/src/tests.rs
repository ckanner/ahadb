#![cfg(test)]
use super::*;
use ahadb_peer::{Endpoint, Link};
use ahadb_transaction::Id;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use serde_json::{Value, json};
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Duration};
use tempfile::{TempDir, tempdir};
use tokio::{net::TcpListener, time::timeout};

fn spec() -> Value {
    json!({"format":1,"deployment":93,"databases":[{
        "group":45,"group_incarnation":2,"tenant":8,"database":5,"branch":1,"incarnation":10,"generation":11,
        "creation":61,"owner":2,"election":true,"tasks":16,"width":8,"weight":2,"max_entries":128,"max_cancellations":32,"max_retained_bytes":1048576,
        "subjects":[{"subject":31,"epoch":9,"write":true,"query":true,"lookup":true,"cancel":true}]
    }]})
}

fn config(hash: &str) -> Value {
    json!({
        "format":"ahadb.boot.1","bundle_sha256":hash,"node":2,"boot":112,"volumes":[41,42,43],
        "launches":[1,2,3],"mode":"create","tick_ms":20,"client":"127.0.0.1:0",
        "peers":["127.0.0.1:0","127.0.0.1:1"]
    })
}

struct Setup {
    _tmp: TempDir,
    cfg: PathBuf,
    data: PathBuf,
    boot: Value,
}

impl Setup {
    fn new() -> Self {
        let tmp = tempdir().unwrap();
        let cfg = tmp.path().join("cfg");
        let data = tmp.path().join("volume");
        fs::create_dir(&cfg).unwrap();
        fs::create_dir(&data).unwrap();
        let input = tmp.path().join("spec.json");
        fs::write(&input, spec().to_string()).unwrap();
        let bundle = cfg.join("bundle.json");
        issue(&input, &bundle).unwrap();
        let digest = hex::encode(pin(&fs::read(bundle).unwrap()));
        fs::write(cfg.join("grants.json"), b"[]").unwrap();
        let mut root = CertificateParams::new(Vec::new()).unwrap();
        root.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        root.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        let key = KeyPair::generate().unwrap();
        fs::write(
            cfg.join("authority.der"),
            root.self_signed(&key).unwrap().der(),
        )
        .unwrap();
        let issuer = Issuer::new(root, key);
        for voter in 1u128..=3 {
            let link = Link {
                deployment: Id::new(93).unwrap(),
                local: Id::new(voter).unwrap(),
                remote: Id::new(4).unwrap(),
            };
            let key = KeyPair::generate().unwrap();
            let cert = CertificateParams::new(vec![link.server_name()])
                .unwrap()
                .signed_by(&key, &issuer)
                .unwrap();
            fs::write(cfg.join(format!("peer-{voter}.der")), cert.der()).unwrap();
            if voter == 2 {
                fs::write(cfg.join("peer.key"), key.serialize_der()).unwrap();
            }
        }
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec!["localhost".into()])
            .unwrap()
            .signed_by(&key, &issuer)
            .unwrap();
        fs::write(cfg.join("client.der"), cert.der()).unwrap();
        fs::write(cfg.join("client.key"), key.serialize_der()).unwrap();
        let me = Self {
            _tmp: tmp,
            cfg,
            data,
            boot: config(&digest),
        };
        me.write(&me.boot);
        me
    }
    fn write(&self, boot: &Value) {
        fs::write(self.cfg.join("boot.json"), boot.to_string()).unwrap();
    }
    async fn outcome(&self) -> Result<()> {
        let (send, stop) = oneshot::channel();
        send.send(()).unwrap();
        serve(&self.cfg, &self.data, Ok(stop)).await
    }
}

#[test]
fn executable_reports_failure_for_non_command_arguments() {
    assert_eq!(main(), ExitCode::FAILURE);
    assert_eq!(status(Ok(())), ExitCode::SUCCESS);
}

#[tokio::test]
async fn cli_requires_known_commands_and_only_issues_a_private_new_file() {
    let root = tempdir().unwrap();
    let input = root.path().join("spec.json");
    let output = root.path().join("out");
    let args = |cmd: &str| {
        [
            OsString::from(cmd),
            input.clone().into_os_string(),
            output.clone().into_os_string(),
        ]
    };
    assert_eq!(entry(&[]).await, Err(Error::Usage));
    assert_eq!(entry(&args("update")).await, Err(Error::Usage));
    assert_eq!(entry(&args("serve")).await, Err(Error::File));
    assert_eq!(entry(&args("prepare")).await, Err(Error::File));
    fs::write(&input, b"{}").unwrap();
    assert_eq!(entry(&args("prepare")).await, Err(Error::Document));
    fs::write(&input, spec().to_string()).unwrap();
    entry(&args("prepare")).await.unwrap();
    assert_eq!(
        output.metadata().unwrap().permissions().mode() & 0o777,
        0o600
    );
    let bytes = fs::read(&output).unwrap();
    assert_eq!(entry(&args("prepare")).await, Err(Error::File));
    assert_eq!(bytes, fs::read(&output).unwrap());
    assert_eq!(load(&output, bytes.len() - 1), Err(Error::TooLarge));
    assert_eq!(load(&output, bytes.len()).unwrap(), bytes);
    assert_eq!(load(root.path(), 1), Err(Error::File));
    assert!(publish(&mut File::open(&output).unwrap(), b"discard").is_err());
}

#[tokio::test]
async fn independent_signals_complete_or_reject_before_open() {
    let first = SignalKind::user_defined1();
    let second = SignalKind::user_defined2();
    let invalid = SignalKind::from_raw(-1);
    assert_eq!(listen(invalid, second).err(), Some(Error::Signal));
    assert_eq!(listen(first, invalid).err(), Some(Error::Signal));
    let cfg = tempdir().unwrap();
    assert_eq!(
        serve(cfg.path(), cfg.path(), Err(Error::Signal)).await,
        Err(Error::Signal)
    );
    for sig in ["-USR1", "-USR2"] {
        let done = listen(first, second).unwrap();
        assert!(
            std::process::Command::new("kill")
                .args([sig, &std::process::id().to_string()])
                .status()
                .unwrap()
                .success()
        );
        timeout(Duration::from_secs(5), done)
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn each_missing_dependency_fails_before_creation_or_network_admission() {
    let me = Setup::new();
    for name in [
        "boot.json",
        "bundle.json",
        "grants.json",
        "client.der",
        "client.key",
        "authority.der",
        "peer-2.der",
        "peer.key",
        "peer-1.der",
        "peer-3.der",
    ] {
        let path = me.cfg.join(name);
        let tmp = me.cfg.join("off");
        fs::rename(&path, &tmp).unwrap();
        assert_eq!(me.outcome().await, Err(Error::File), "{name}");
        fs::rename(&tmp, &path).unwrap();
    }
    for (name, bad) in [
        ("format", json!("ahadb.boot.2")),
        ("node", json!(0)),
        ("node", json!(4)),
        ("volumes", json!([1, 1, 3])),
        ("volumes", json!([1, 2, 2])),
        ("volumes", json!([1, 2, 1])),
        ("launches", json!([1, 0, 1])),
        ("mode", json!("auto")),
        ("bundle_sha256", json!("00")),
        ("bundle_sha256", json!("aa".repeat(32))),
        ("peer", json!("ignored")),
    ] {
        let mut b = me.boot.clone();
        b[name] = bad;
        me.write(&b);
        assert_eq!(me.outcome().await, Err(Error::Document), "{name}");
    }
    me.write(&me.boot);
    let grants = me.cfg.join("grants.json");
    fs::write(&grants, b"[{}]").unwrap();
    assert_eq!(me.outcome().await, Err(Error::Document));
    fs::write(grants, b"[]").unwrap();
    let key = me.cfg.join("client.key");
    fs::write(key, b"invalid").unwrap();
    assert_eq!(me.outcome().await, Err(Error::Tls));
    assert_eq!(me.data.read_dir().unwrap().count(), 0);
}

#[tokio::test]
async fn occupied_addresses_and_partial_or_wrong_state_cannot_authorize_recreation() {
    let me = Setup::new();
    let used = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let busy = json!(used.local_addr().unwrap());
    let mut b = me.boot.clone();
    b["client"] = busy.clone();
    me.write(&b);
    assert_eq!(me.outcome().await, Err(Error::Bind));
    b = me.boot.clone();
    b["peers"][0] = busy;
    me.write(&b);
    assert_eq!(me.outcome().await, Err(Error::Bind));
    b = me.boot.clone();
    b["mode"] = json!("fenced");
    me.write(&b);
    assert_eq!(me.outcome().await, Err(Error::Startup));
    assert_eq!(me.data.read_dir().unwrap().count(), 0);
    me.write(&me.boot);
    let (site, connections) = boot::open(&me.cfg, &me.data).await.unwrap();
    let roster = connections.roster.unwrap();
    assert_eq!(roster.launch.get(), 2);
    assert_eq!(
        roster.members.map(|m| m.volume_incarnation.get()),
        [41, 42, 43]
    );
    assert_eq!(roster.members.map(|m| m.node.get()), [1, 2, 3]);
    assert_eq!(roster.members.map(|m| m.deployment.get()), [93; 3]);
    let [x, y] = &connections.peers;
    assert_eq!((x.node, x.epoch.get()), (1, 1));
    assert_eq!((y.node, y.epoch.get()), (3, 3));
    assert!(matches!(x.endpoint, Endpoint::Listen(_)));
    assert!(matches!(y.endpoint, Endpoint::Dial(_)));
    assert_eq!(
        x.credentials.certificate.as_ref(),
        fs::read(me.cfg.join("peer-2.der")).unwrap()
    );
    assert_eq!(
        y.credentials.peer.as_ref(),
        fs::read(me.cfg.join("peer-3.der")).unwrap()
    );
    assert_eq!(connections.tls.send_tls13_tickets, 0);
    assert_eq!(connections.limits.request_ms.get(), 5000);
    assert_eq!(connections.limits.transactions.database.get(), 128);
    assert_eq!(connections.limits.resolution.database.get(), 64);
    drop((site, connections));
    assert_eq!(me.outcome().await, Err(Error::Startup));
    b["boot"] = json!(115);
    b["launches"] = json!([1, 4, 3]);
    me.write(&b);
    me.outcome().await.unwrap();
    b["boot"] = json!(116);
    b["launches"] = json!([1, 5, 3]);
    me.write(&b);
    fs::write(me.cfg.join("authority.der"), b"corrupt").unwrap();
    assert_eq!(me.outcome().await, Err(Error::Runtime));
}

#[tokio::test]
async fn rolling_volume_never_reopens_without_approved_external_progress() {
    let me = Setup::new();
    let witness = tempdir().unwrap();
    let path = witness.path();
    let set = |mode: Value, generation: u64| {
        let mut b = me.boot.clone();
        b["mode"] = mode;
        b["boot"] = json!(200 + generation);
        b["launches"] = json!([1, generation, 1]);
        me.write(&b);
    };
    set(json!({"resume":path}), 4);
    assert_eq!(me.outcome().await, Err(Error::Startup));
    set(json!({"install":path}), 5);
    me.outcome().await.unwrap();
    let active = me.data.join("rolling-v1");
    assert!(active.join("45-2").is_dir());
    assert_eq!(
        active.metadata().unwrap().permissions().mode() & 0o777,
        0o700
    );
    let seal = path.join("45-2/progress");
    assert!(seal.is_file());
    let original = fs::read(&seal).unwrap();
    for (i, mode) in [json!("fenced"), json!("create"), json!({"install":path})]
        .into_iter()
        .enumerate()
    {
        set(mode, i as u64 + 6);
        assert_eq!(me.outcome().await, Err(Error::Startup));
    }
    set(json!({"resume":path}), 9);
    me.outcome().await.unwrap();
    set(json!({"resume":path}), 10);
    fs::write(&seal, &original[..10]).unwrap();
    assert_eq!(me.outcome().await, Err(Error::Startup));
    fs::remove_file(&seal).unwrap();
    assert_eq!(me.outcome().await, Err(Error::Startup));
    assert!(!seal.exists());
}

#[tokio::test]
async fn progress_must_be_absolute_disjoint_and_empty_at_install() {
    let me = Setup::new();
    let store = tempdir().unwrap();
    let data = &me.data;
    let absent = tempdir().unwrap();
    let root = data.parent().unwrap();
    let alias = root.join("link");
    std::os::unix::fs::symlink(data, &alias).unwrap();
    assert!(matches!(
        boot::open(&me.cfg, Path::new(".")).await,
        Err(Error::Startup)
    ));
    fs::write(store.path().join("old"), b"not empty").unwrap();
    for p in [Path::new("relative"), data, root, &alias, store.path()] {
        let mut b = me.boot.clone();
        b["mode"] = json!({"install":p});
        me.write(&b);
        assert_eq!(me.outcome().await, Err(Error::Startup));
    }
    let marker = data.join("rolling-v1");
    assert!(!marker.exists());
    let mut b = me.boot.clone();
    b["mode"] = json!({"resume":absent.path()});
    me.write(&b);
    fs::write(&marker, b"x").unwrap();
    assert_eq!(me.outcome().await, Err(Error::Startup));
    fs::remove_file(&marker).unwrap();
    std::os::unix::fs::symlink(store.path(), &marker).unwrap();
    assert_eq!(me.outcome().await, Err(Error::Startup));
}

#[tokio::test]
async fn unreadable_or_missing_roots_do_not_authorize_fresh_installation() {
    let me = Setup::new();
    let bad = tempdir().unwrap();
    let missing = bad.path().join("absent");
    let file = bad.path().join("ordinary-file");
    fs::write(&file, b"keep").unwrap();
    for data in [&file, &missing] {
        assert!(matches!(
            boot::open(&me.cfg, data).await,
            Err(Error::Startup)
        ));
        let mut b = me.boot.clone();
        b["mode"] = json!({"install":data});
        me.write(&b);
        assert_eq!(me.outcome().await, Err(Error::Startup));
        me.write(&me.boot);
    }
    let mut b = me.boot.clone();
    b["mode"] = json!("fenced");
    me.write(&b);
    assert!(matches!(
        boot::open(&me.cfg, &file).await,
        Err(Error::Startup)
    ));
    assert_eq!(fs::read(file).unwrap(), b"keep");
    assert!(!missing.exists());
    assert!(me.data.read_dir().unwrap().next().is_none());
}

#[test]
fn layout_rejects_aliases_or_downgrade_before_any_database_is_consulted() {
    use boot::Mode;
    // Existing, otherwise valid paths ensure the check for absolute inputs
    // cannot be credited for a later directory lookup rejecting a missing path.
    let work = tempfile::tempdir_in(".").unwrap();
    let data = tempdir().unwrap();
    let relative = Path::new(".").join(work.path().file_name().unwrap());
    assert!(relative.is_dir() && !relative.is_absolute());
    assert!(Mode::Create.mount(&relative).is_err());
    assert!(Mode::Install(relative).mount(data.path()).is_err());
    assert_eq!(data.path().read_dir().unwrap().count(), 0);

    let other = tempdir().unwrap();
    let witness = other.path().to_path_buf();
    let root = data.path();
    let child = root.join("witness");
    fs::create_dir(&child).unwrap();
    assert!(Mode::Create.mount(root).is_err());
    assert!(Mode::Fenced.mount(root).is_ok());
    let marker = root.join("rolling-v1");
    fs::write(&marker, b"not a directory").unwrap();
    assert!(Mode::Resume(witness.clone()).mount(root).is_err());
    fs::remove_file(&marker).unwrap();
    fs::create_dir(&marker).unwrap();
    assert!(Mode::Resume(witness).mount(root).is_ok());
    assert!(Mode::Fenced.mount(root).is_err());
    assert!(Mode::Resume(child).mount(root).is_err());
    assert!(
        Mode::Resume(root.parent().unwrap().to_owned())
            .mount(root)
            .is_err()
    );
    assert!(Mode::Resume(root.to_owned()).mount(root).is_err());
}

#[tokio::test]
async fn events_require_the_exact_key_before_mount_or_bind() {
    let me = Setup::new();
    let mut doc = spec();
    let mut cfg = me.boot.clone();
    for key in [[0; 32], [83; 32]] {
        doc["format"] = json!(2);
        doc["cursor_sha256"] = json!(hex::encode(pin(&key)));
        doc["databases"][0]["subjects"][0]["projects"] = json!([200]);
        let bytes = prepare(doc.to_string().as_bytes()).unwrap();
        cfg["bundle_sha256"] = json!(hex::encode(pin(&bytes)));
        fs::write(me.cfg.join("bundle.json"), bytes).unwrap();
        me.write(&cfg);
        let file = me.cfg.join("cursor.key");
        assert_eq!(me.outcome().await, Err(Error::File));
        fs::write(&file, &key[..31]).unwrap();
        assert_eq!(me.outcome().await, Err(Error::File));
        fs::write(&file, [key[0]; 33]).unwrap();
        assert_eq!(me.outcome().await, Err(Error::Document));
        fs::write(&file, [22; 32]).unwrap();
        assert_eq!(me.outcome().await, Err(Error::Document));
        assert_eq!(me.data.read_dir().unwrap().count(), 0);
        fs::write(&file, key).unwrap();
        if key[0] == 0 {
            assert_eq!(me.outcome().await, Err(Error::Document));
            fs::remove_file(file).unwrap();
        } else {
            assert!(boot::open(&me.cfg, &me.data).await.is_ok());
        }
    }
}

#[tokio::test]
async fn content_policy_cannot_reinterpret_an_existing_volume_in_either_direction() {
    for enabled in [false, true] {
        let me = Setup::new();
        let key = [83; 32];
        fs::write(me.cfg.join("cursor.key"), key).unwrap();
        let configure = |active, step| {
            let mut doc = spec();
            doc["format"] = if active { json!(3) } else { json!(2) };
            doc["cursor_sha256"] = json!(hex::encode(pin(&key)));
            doc["databases"][0]["subjects"][0]["projects"] = json!([200]);
            if active {
                doc["databases"][0]["content"] = json!(true);
            }
            let bytes = prepare(doc.to_string().as_bytes()).unwrap();
            let mut cfg = me.boot.clone();
            cfg["bundle_sha256"] = json!(hex::encode(pin(&bytes)));
            cfg["boot"] = json!(112 + step);
            cfg["launches"] = json!([1, 2 + step, 3]);
            if step > 0 {
                cfg["mode"] = json!("fenced");
            }
            fs::write(me.cfg.join("bundle.json"), bytes).unwrap();
            me.write(&cfg);
        };
        configure(enabled, 0);
        me.outcome().await.unwrap();
        let name = if enabled { "45-2-content-3" } else { "45-2" };
        assert!(me.data.join(name).is_dir());
        configure(!enabled, 1);
        assert_eq!(me.outcome().await, Err(Error::Startup));
        assert_eq!(me.data.read_dir().unwrap().count(), 1);
        configure(enabled, 2);
        me.outcome().await.unwrap();
    }
}
