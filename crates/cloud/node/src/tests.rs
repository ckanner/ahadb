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
        serve(&self.cfg, &self.data, None, Ok(stop)).await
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
        serve(cfg.path(), cfg.path(), None, Err(Error::Signal)).await,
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
    let (site, connections, _) = boot::open(&me.cfg, &me.data, None).await.unwrap();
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
        boot::open(&me.cfg, Path::new("."), None).await,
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
            boot::open(&me.cfg, data, None).await,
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
        boot::open(&me.cfg, &file, None).await,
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
            assert!(boot::open(&me.cfg, &me.data, None).await.is_ok());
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

// Issue fresh, disposable keys outside the node. Neither the boot code nor
// the test operator computes authority from an on-disk progress record.
struct Signed {
    registry: Value,
    enrollment: ahadb_provision::Enrollment,
    keys: [KeyPair; 3],
}

impl Signed {
    fn new(setup: &Setup) -> Self {
        let keys = [(); 3].map(|_| KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap());
        let members = [1u128, 2, 3].map(|n| ahadb_transaction::Identity {
            node: Id::new(n).unwrap(),
            deployment: Id::new(93).unwrap(),
            volume_incarnation: Id::new(40 + n).unwrap(),
        });
        let enrollment = ahadb_provision::Enrollment {
            revision: Id::new(10).unwrap(),
            members,
            bundle: pin(&fs::read(setup.cfg.join("bundle.json")).unwrap()),
            public_keys: keys
                .each_ref()
                .map(|pair| pair.public_key_raw().try_into().unwrap()),
        };
        let registry = json!({"format":"ahadb.attestation.3", "deployment":93, "revision":10,
            "bundle_sha256":setup.boot["bundle_sha256"],
            "members":([0,1,2].map(|i| json!({"node":i+1, "volume_incarnation":41+i,
                "public_key":hex::encode(enrollment.public_keys[i])})))});
        Self {
            registry,
            enrollment,
            keys,
        }
    }
    fn write(&self, setup: &Setup) {
        fs::write(
            setup.cfg.join("attestation.json"),
            self.registry.to_string(),
        )
        .unwrap();
        let key = setup.cfg.join("signer.key");
        fs::write(&key, self.keys[1].serialize_der()).unwrap();
        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).unwrap();
    }
    fn config(&self, me: &Setup, root: &Path, generation: u32) -> Value {
        let mut cfg = me.boot.clone();
        let name = if generation == 1 {
            "install_attested"
        } else {
            "resume_attested"
        };
        cfg["format"] = json!("ahadb.boot.3");
        cfg["boot"] = json!(300 + generation);
        cfg["launches"] = json!([1, generation, 1]);
        cfg["mode"] = json!({(name):{"progress":root, "approved_sha256":hex::encode(self.enrollment.digest().unwrap())}});
        cfg
    }
}

#[tokio::test]
async fn boot_version_covers_every_mode_and_cannot_mix_legacy_and_signing_files() {
    let me = Setup::new();
    let witness = tempdir().unwrap();
    let path = witness.path();
    let signer = Signed::new(&me);
    for mode in [
        json!("create"),
        json!("fenced"),
        json!({"install":path}),
        json!({"resume":path}),
    ] {
        let mut cfg = me.boot.clone();
        cfg["format"] = json!("ahadb.boot.3");
        cfg["mode"] = mode;
        me.write(&cfg);
        assert_eq!(me.outcome().await, Err(Error::Document));
    }
    for generation in [1, 2] {
        let mut cfg = signer.config(&me, path, generation);
        cfg["format"] = json!("ahadb.boot.1");
        me.write(&cfg);
        assert_eq!(me.outcome().await, Err(Error::Document));
    }
    let mut cfg = signer.config(&me, path, 1);
    for invalid in [
        json!({"progress":path}),
        json!({"progress":path,"approved_sha256":"xx"}),
        json!({"progress":path,"approved_sha256":null}),
        json!({"progress":path,"approved_sha256":hex::encode([1;32]),"unknown":true}),
    ] {
        cfg["mode"]["install_attested"] = invalid;
        me.write(&cfg);
        assert_eq!(me.outcome().await, Err(Error::Document));
    }
    signer.write(&me);
    me.write(&me.boot);
    assert_eq!(me.outcome().await, Err(Error::Document));
    fs::remove_file(me.cfg.join("attestation.json")).unwrap();
    assert_eq!(me.outcome().await, Err(Error::Document));
    assert_eq!(me.data.read_dir().unwrap().count(), 0);
    assert_eq!(path.read_dir().unwrap().count(), 0);
}

#[tokio::test]
async fn private_signer_is_checked_before_bind_and_never_accepted_as_a_tls_key() {
    use std::os::unix::fs::{MetadataExt, symlink};
    let me = Setup::new();
    let witness = tempdir().unwrap();
    let signer = Signed::new(&me);
    let busy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = signer.config(&me, witness.path(), 1);
    cfg["client"] = json!(busy.local_addr().unwrap().to_string());
    me.write(&cfg);
    assert_eq!(me.outcome().await, Err(Error::File));
    signer.write(&me);
    let file = me.cfg.join("signer.key");
    let meta = fs::metadata(&file).unwrap();
    assert!(!boot::signing::private(&meta, meta.uid() ^ 1));
    assert_eq!(me.outcome().await, Err(Error::Bind));
    for mode in [0o640, 0o644, 0o700, 0o1600] {
        fs::set_permissions(&file, fs::Permissions::from_mode(mode)).unwrap();
        assert_eq!(me.outcome().await, Err(Error::File));
    }
    fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
    let alias = me.cfg.join("spare");
    fs::hard_link(&file, &alias).unwrap();
    assert_eq!(me.outcome().await, Err(Error::File));
    fs::remove_file(&file).unwrap();
    assert_eq!(me.outcome().await, Err(Error::File));
    symlink(&alias, &file).unwrap();
    assert_eq!(me.outcome().await, Err(Error::File));
    fs::remove_file(&file).unwrap();
    fs::create_dir(&file).unwrap();
    assert_eq!(me.outcome().await, Err(Error::File));
    fs::remove_dir(&file).unwrap();
    fs::rename(&alias, &file).unwrap();
    fs::write(&file, [7; 4097]).unwrap();
    assert_eq!(me.outcome().await, Err(Error::File));
    for wrong in [vec![], signer.keys[0].serialize_der(), vec![0; 4096]] {
        fs::write(&file, wrong).unwrap();
        assert_eq!(me.outcome().await, Err(Error::Document));
    }
    signer.write(&me);
    let registry = me.cfg.join("attestation.json");
    fs::write(&registry, b"{}").unwrap();
    assert_eq!(me.outcome().await, Err(Error::Document));
    signer.write(&me);
    let cert = CertificateParams::new(vec!["localhost".into()])
        .unwrap()
        .self_signed(&signer.keys[2])
        .unwrap();
    for name in [
        "authority.der",
        "peer-1.der",
        "peer-2.der",
        "peer-3.der",
        "client.der",
    ] {
        let path = me.cfg.join(name);
        let original = fs::read(&path).unwrap();
        fs::remove_file(&path).unwrap();
        assert_eq!(me.outcome().await, Err(Error::File));
        fs::write(&path, cert.der()).unwrap();
        assert_eq!(me.outcome().await, Err(Error::Document));
        fs::write(&path, b"invalid").unwrap();
        assert_eq!(me.outcome().await, Err(Error::Tls));
        fs::write(&path, original).unwrap();
    }
    assert_eq!(me.outcome().await, Err(Error::Bind));
    cfg["mode"]["install_attested"]["approved_sha256"] = json!(hex::encode([42; 32]));
    me.write(&cfg);
    assert_eq!(me.outcome().await, Err(Error::Document));
    assert_eq!(me.data.read_dir().unwrap().count(), 0);
    assert_eq!(witness.path().read_dir().unwrap().count(), 0);
}

#[tokio::test]
async fn signed_restart_uses_the_same_witness_even_before_the_first_cut() {
    let me = Setup::new();
    let witness = tempdir().unwrap();
    let path = witness.path();
    let mut signer = Signed::new(&me);
    signer.write(&me);
    let private = me.cfg.join("signer.key");
    fs::set_permissions(&private, fs::Permissions::from_mode(0o400)).unwrap();
    me.write(&signer.config(&me, path, 1));
    me.outcome().await.unwrap();
    let storage = me.data.join("rolling-v3");
    assert!(storage.join("attested-45-2").is_dir());
    assert_eq!(
        storage.metadata().unwrap().permissions().mode() & 0o777,
        0o700
    );
    let file = path.join("45-2/progress");
    let seal = fs::read(&file).unwrap();
    assert_eq!(seal.len(), 770);
    assert_eq!(&seal[..8], b"AHADBRT3");
    assert_eq!(seal[8..40], signer.enrollment.digest().unwrap());
    me.write(&signer.config(&me, path, 2));
    me.outcome().await.unwrap();
    fs::set_permissions(&private, fs::Permissions::from_mode(0o600)).unwrap();
    let legacy = me.data.join("rolling-v1");
    fs::create_dir(&legacy).unwrap();
    me.write(&signer.config(&me, path, 3));
    assert_eq!(me.outcome().await, Err(Error::Startup));
    fs::remove_dir(legacy).unwrap();

    // A freshly authorized revision must not reinterpret an old witness.
    signer.enrollment.revision = Id::new(11).unwrap();
    signer.registry["revision"] = json!(11);
    signer.write(&me);
    me.write(&signer.config(&me, path, 4));
    assert_eq!(me.outcome().await, Err(Error::Startup));
    assert_eq!(fs::read(&file).unwrap(), seal);
    signer.enrollment.revision = Id::new(10).unwrap();
    signer.registry["revision"] = json!(10);
    signer.write(&me);
    me.write(&signer.config(&me, path, 5));
    me.outcome().await.unwrap();
    fs::remove_file(&private).unwrap();
    fs::remove_file(me.cfg.join("attestation.json")).unwrap();
    for mode in [
        json!("create"),
        json!("fenced"),
        json!({"resume":path}),
        json!({"install":path}),
    ] {
        let mut cfg = me.boot.clone();
        cfg["mode"] = mode;
        me.write(&cfg);
        assert_eq!(me.outcome().await, Err(Error::Startup));
        // Even passing the inner directory directly cannot bypass v3.
        assert!(matches!(
            boot::open(&me.cfg, &storage, None).await,
            Err(Error::Startup)
        ));
    }
    signer.write(&me);
    me.write(&signer.config(&me, path, 6));
    me.outcome().await.unwrap();
    me.write(&signer.config(&me, path, 7));
    fs::write(&file, &seal[40..354]).unwrap();
    assert_eq!(me.outcome().await, Err(Error::Startup));
    fs::remove_file(&file).unwrap();
    assert_eq!(me.outcome().await, Err(Error::Startup));
    assert!(!file.exists());
}

#[tokio::test]
async fn cannot_enable_signed_transfer_on_an_existing_unsigned_database() {
    let me = Setup::new();
    let witness = tempdir().unwrap();
    let mut cfg = me.boot.clone();
    cfg["mode"] = json!({"install":witness.path()});
    me.write(&cfg);
    me.outcome().await.unwrap();
    let file = witness.path().join("45-2/progress");
    let seal = fs::read(&file).unwrap();
    let signer = Signed::new(&me);
    signer.write(&me);
    for generation in [1, 2] {
        me.write(&signer.config(&me, witness.path(), generation));
        assert_eq!(me.outcome().await, Err(Error::Startup));
    }
    assert_eq!(fs::read(file).unwrap(), seal);
    assert!(!me.data.join("rolling-v3").exists());
}

#[tokio::test]
async fn signed_boot_rejects_config_nested_in_either_writable_root_and_aliases() {
    let me = Setup::new();
    let witness = tempdir().unwrap();
    let signer = Signed::new(&me);
    signer.write(&me);
    let missing = me.cfg.join("missing");
    assert!(boot::signing::separate_config(&missing, &me.data, witness.path()).is_err());
    me.write(&signer.config(&me, &missing, 1));
    assert_eq!(me.outcome().await, Err(Error::Startup));
    let regular = me.data.parent().unwrap().join("bad-root");
    fs::write(&regular, b"invalid directory").unwrap();
    me.write(&signer.config(&me, witness.path(), 2));
    assert!(matches!(
        boot::open(&me.cfg, &regular, None).await,
        Err(Error::Startup)
    ));
    let child = me.cfg.join("writable");
    fs::create_dir(&child).unwrap();
    let alias = witness.path().join("alias");
    std::os::unix::fs::symlink(&child, &alias).unwrap();
    for bad in [me.cfg.as_path(), me.cfg.parent().unwrap(), &child, &alias] {
        me.write(&signer.config(&me, bad, 1));
        assert_eq!(me.outcome().await, Err(Error::Startup));
        me.write(&signer.config(&me, witness.path(), 1));
        assert!(matches!(
            boot::open(&me.cfg, bad, None).await,
            Err(Error::Startup)
        ));
    }
    assert_eq!(me.data.read_dir().unwrap().count(), 0);
    assert_eq!(child.read_dir().unwrap().count(), 0);
}

#[test]
fn open_signer_fails_closed_on_descriptor_stat_and_read_errors() {
    use std::io::ErrorKind;
    let tmp = tempdir().unwrap();
    let path = tmp.path().join("key");
    let write_only = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&path)
        .unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(&path, b"temporary").unwrap();
    let reader = File::open(&path).unwrap();
    let denied = boot::signing::checked_key(reader, |_| Err(ErrorKind::PermissionDenied.into()));
    assert_eq!(denied.err().unwrap().kind(), ErrorKind::PermissionDenied);
    // Reading this still-open descriptor must fail even with valid metadata.
    assert!(boot::signing::checked_key(write_only, File::metadata).is_err());
}

const CONTROL_LINE: &str = concat!(
    r#"{"op":"freeze","deployment":93,"group":45,"group_incarnation":2,"tenant":8,"database":5,"branch":1,"#,
    r#""incarnation":10,"generation":11,"freeze_id":111}"#,
    "\n"
);

#[test]
fn control_protocol_is_a_single_strict_named_record_and_has_stable_replies() {
    use ahadb_site::Boundary;
    use ahadb_transaction::Freeze;
    use control::Request;
    let id = |n| Id::new(n).unwrap();
    let valid = CONTROL_LINE;
    for invalid in [
        valid.trim().to_owned(),
        format!("{valid}{valid}"),
        format!("{valid} "),
        format!("{} \n", valid),
        valid.replace('\n', "\r\n"),
        valid.replace("111", "0"),
        valid.replace("111", "true"),
        valid.replace("111", "\"111\""),
        valid.replace("111", "111,\"freeze_id\":111"),
        valid.replace("111", "111,\"other\":1"),
        valid.replace("freeze\"", "unlock\""),
        valid.replace("group_incarnation", "missing"),
        "[\"freeze\",93,45,2,8,5,1,10,11,111]\n".into(),
        format!("{}{}", " ".repeat(1025 - valid.len()), valid),
    ] {
        assert!(Request::parse(invalid.as_bytes()).is_none(), "{invalid}");
    }
    assert!(
        Request::parse(format!("{}{}", " ".repeat(1024 - valid.len()), valid).as_bytes()).is_some()
    );
    let response = |raw: &str, f| Request::parse(raw.as_bytes()).unwrap().response(Some(f));
    let state = Boundary::Frozen {
        decision: Freeze {
            id: id(111),
            index: 92,
        },
        cut: 14,
        root: [171; 32],
    };
    let inspect = valid.replace("freeze\"", "inspect\"");
    assert_eq!(response(&inspect, Boundary::Open), r#"{"code":"OPEN"}"#);
    assert_eq!(
        response(&valid.replace("111", "112"), state),
        r#"{"code":"CONFLICT"}"#
    );
    let record = response(valid, state);
    assert_eq!(record, response(&inspect, state));
    let mut expected: Value = serde_json::from_str(valid).unwrap();
    expected.as_object_mut().unwrap().remove("op");
    expected["code"] = json!("FROZEN");
    expected["cut"] = json!(14);
    expected["index"] = json!(92);
    expected["root"] = json!("ab".repeat(32));
    assert_eq!(serde_json::from_str::<Value>(&record).unwrap(), expected);
}

fn private_dir() -> TempDir {
    let dir = tempfile::Builder::new()
        .prefix("aha")
        .tempdir_in("/tmp")
        .unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    dir
}

#[tokio::test]
async fn control_requires_an_independent_single_owner_endpoint_and_never_unlinks_a_name() {
    use control::{bind, owner, private};
    let dir = private_dir();
    let root = dir.path();
    let socket = root.join("request");
    let child = root.join("child");
    fs::create_dir(&child).unwrap();
    let uid = owner();
    assert!(!private(&root.metadata().unwrap(), uid.wrapping_add(1)));
    assert!(bind(Path::new("relative"), &[]).is_err());
    assert!(bind(Path::new("/"), &[]).is_err());
    assert!(bind(&socket, &[&child]).is_err());
    assert!(bind(&socket, &[root]).is_err());
    assert!(bind(&socket, &[root.parent().unwrap()]).is_err());
    assert!(bind(&socket, &[&root.join("missing")]).is_err());
    let missing = root.join("missing");
    assert!(bind(&missing.join("port"), &[]).is_err());
    assert!(control::disjoint(&missing, &[]).is_err());
    let detached = root.join("detached");
    let early = tokio::net::UnixListener::bind(&detached).unwrap();
    fs::remove_file(&detached).unwrap();
    assert!(control::secure(&detached, early).is_err());
    let alias = root.join("alias");
    std::os::unix::fs::symlink(&child, &alias).unwrap();
    assert!(bind(&alias.join("request"), &[]).is_err());
    fs::set_permissions(root, fs::Permissions::from_mode(0o750)).unwrap();
    assert!(bind(&socket, &[]).is_err());
    fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(&socket, b"old").unwrap();
    assert!(!private(&socket.metadata().unwrap(), uid));
    assert!(bind(&socket, &[]).is_err());
    assert_eq!(fs::read(&socket).unwrap(), b"old");
    let path = root.join("fresh");
    let listener = bind(&path, &[]).unwrap();
    assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    assert!(bind(&path, &[]).is_err());
    drop(listener);
    assert!(bind(&path, &[]).is_err());
}

async fn control_exchange(path: &Path, line: &str) -> Vec<u8> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut conn = tokio::net::UnixStream::connect(path).await.unwrap();
    conn.write_all(line.as_bytes()).await.unwrap();
    conn.shutdown().await.unwrap();
    let mut response = vec![];
    conn.read_to_end(&mut response).await.unwrap();
    response
}

#[tokio::test]
async fn control_handles_bad_frames_unknown_groups_and_shutdown_during_io() {
    use tokio::net::UnixStream;
    let (mut server, _client) = UnixStream::pair().unwrap();
    assert!(
        control::read(&mut server, Ok(control::owner().wrapping_add(1)))
            .await
            .is_none()
    );
    let dir = private_dir();
    assert!(
        control::read(&mut server, Err(std::io::ErrorKind::Interrupted.into()))
            .await
            .is_none()
    );
    struct Fault;
    impl tokio::io::AsyncRead for Fault {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            _: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Err(std::io::ErrorKind::ConnectionReset.into()))
        }
    }
    assert!(
        control::read(&mut Fault, Ok(control::owner()))
            .await
            .is_none()
    );
    let socket = dir.path().join("private");
    let listener = control::bind(&socket, &[]).unwrap();
    let empty = ahadb_site::Controls::new();
    control::turn(Err(std::io::ErrorKind::Interrupted.into()), &empty).await;
    let node = async {
        assert!(control_exchange(&socket, "not JSON\n").await.is_empty());
        assert_eq!(
            control_exchange(&socket, CONTROL_LINE).await,
            b"{\"code\":\"UNKNOWN\"}\n"
        );
        let request = CONTROL_LINE.replace("freeze\"", "inspect\"");
        assert_eq!(
            control_exchange(&socket, &request).await,
            b"{\"code\":\"UNKNOWN\"}\n"
        );
        let _incomplete = UnixStream::connect(&socket).await.unwrap();
        tokio::task::yield_now().await;
        17
    };
    assert_eq!(
        timeout(
            Duration::from_secs(2),
            control::drive(node, Some((listener, empty)))
        )
        .await
        .unwrap(),
        17
    );
}

#[tokio::test]
async fn control_restarts_only_in_its_own_generation_in_all_storage_modes() {
    let socket_dir = private_dir();
    for mode in 0..3 {
        let me = Setup::new();
        let witness = tempdir().unwrap();
        let signed = (mode == 2).then(|| Signed::new(&me));
        if let Some(proof) = &signed {
            proof.write(&me);
        }
        let boot = |generation| {
            if let Some(proof) = &signed {
                return proof.config(&me, witness.path(), generation);
            }
            let mut b = me.boot.clone();
            b["boot"] = json!(300 + generation);
            b["launches"] = json!([1, generation, 1]);
            b["mode"] = match (mode, generation) {
                (0, 1) => json!("create"),
                (0, _) => json!("fenced"),
                (_, 1) => json!({"install":witness.path()}),
                _ => json!({"resume":witness.path()}),
            };
            b
        };

        for generation in [1, 2] {
            me.write(&boot(generation));
            let path = socket_dir
                .path()
                .join(format!("control-{mode}-{generation}"));
            let (site, connections, endpoint) =
                boot::open(&me.cfg, &me.data, Some(&path)).await.unwrap();
            let (listener, ports) = endpoint.unwrap();
            assert_eq!(ports.len(), 1);
            let request = control::Request::parse(CONTROL_LINE.as_bytes()).unwrap();
            let pending = request.execute(&ports);
            tokio::pin!(pending);
            tokio::select! {
                biased;
                _=&mut pending=>panic!("no local status can prove a quorum"),
                _=tokio::task::yield_now()=>{},
            }
            // One queued, unserviced request already owns the entire
            // coordinator inbox. A second attempt cannot assert an outcome.
            assert!(
                timeout(Duration::from_secs(1), request.execute(&ports))
                    .await
                    .unwrap()
                    .is_none()
            );
            drop((site, connections, listener));
            assert!(
                timeout(Duration::from_secs(1), pending)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        me.write(&boot(3));
        assert!(boot::open(&me.cfg, &me.data, None).await.is_err());
    }
}

#[tokio::test]
async fn control_rejects_missing_and_unsafe_sockets_before_creation_or_plain_reopen() {
    let setup = Setup::new();
    let path = setup.data.join("port");
    let mut cmd = vec![
        OsString::from("serve-controlled"),
        setup.cfg.clone().into_os_string(),
        setup.data.clone().into_os_string(),
    ];
    assert_eq!(entry(&cmd).await, Err(Error::Usage));
    cmd.push(path.into_os_string());
    assert_eq!(entry(&cmd).await, Err(Error::Bind));
    assert_eq!(setup.data.read_dir().unwrap().count(), 0);
    cmd[0] = OsString::from("other");
    assert_eq!(entry(&cmd).await, Err(Error::Usage));
    assert_eq!(setup.outcome().await, Ok(()));
    let mut restart = setup.boot.clone();
    restart["boot"] = json!(113);
    restart["mode"] = json!("fenced");
    restart["launches"] = json!([1, 4, 3]);
    setup.write(&restart);
    let root = private_dir();
    let endpoint = root.path().join("ctrl");
    assert!(matches!(
        boot::open(&setup.cfg, &setup.data, Some(&endpoint)).await,
        Err(Error::Startup)
    ));
}

#[tokio::test]
async fn control_drives_a_real_site_to_shutdown_with_no_admin_connection() {
    let setup = Setup::new();
    let root = private_dir();
    let endpoint = root.path().join("stop");
    let (send, stop) = oneshot::channel();
    send.send(()).unwrap();
    assert_eq!(
        serve(&setup.cfg, &setup.data, Some(&endpoint), Ok(stop)).await,
        Ok(())
    );
    assert!(endpoint.exists());
}
