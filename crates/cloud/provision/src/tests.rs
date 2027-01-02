#![cfg(test)]
use super::*;
use serde_json::{Value, json};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn spec() -> Value {
    json!({"format":1,"deployment":97,"databases":[
        {"group":46,"group_incarnation":2,"tenant":15,"database":5,"branch":1,"incarnation":10,"generation":11,
        "creation":61,"owner":2,"election":true,"tasks":16,"width":8,"weight":2,"max_entries":57600,"max_cancellations":128,"max_retained_bytes":5242880,
        "subjects":[{"subject":31,"epoch":9,"write":true,"query":false,"lookup":true,"cancel":true}]}
    ]})
}
fn issue(spec: &Value) -> Result<Vec<u8>> {
    prepare(spec.to_string().as_bytes())
}
fn check(v: &Value) -> Result<Cluster> {
    let bytes = v.to_string().into_bytes();
    Cluster::open(&bytes, pin(&bytes))
}
fn unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

#[test]
fn two_tenants_multi_scope_installed_in_stable_order() {
    let mut input = spec();
    let mut second = input["databases"][0].clone();
    second["group"] = json!(10);
    second["tenant"] = json!(42);
    second["election"] = json!(false);
    input["databases"].as_array_mut().unwrap().push(second);
    let bytes = issue(&input).unwrap();
    let cluster = Cluster::open(&bytes, pin(&bytes)).unwrap();
    assert_eq!(cluster.deployment().get(), 97);
    let root = tempfile::tempdir().unwrap();
    let dbs = cluster.into_databases(root.path(), Open::Create);
    assert_eq!(dbs.len(), 2);
    assert_eq!(dbs[0].path, root.path().join("10-2"));
    assert_eq!(dbs[0].definition.authority.scope.tenant.get(), 42);
    assert_eq!(dbs[0].definition.ownership, Ownership::Pinned);
    assert_eq!(dbs[1].path, root.path().join("46-2"));
    let d = &dbs[1];
    assert!(matches!(d.open, Open::Create));
    let a = d.definition.authority;
    let s = a.scope;
    assert_eq!(
        [
            s.deployment.get(),
            s.tenant.get(),
            s.database.get(),
            s.branch.get(),
            s.incarnation.get(),
            s.generation.get()
        ],
        [97, 15, 5, 1, 10, 11]
    );
    assert_eq!(a.owner.get(), 2);
    assert_eq!(a.group.get(), 46);
    assert_eq!(d.definition.baseline.tasks, 16);
    assert_eq!(d.definition.creation.get(), 61);
    assert_eq!(d.definition.ownership, Ownership::Election);
    let limits = d.definition.limits;
    assert_eq!(d.width.get(), 8);
    assert_eq!(limits.max_members.get(), 8);
    assert_eq!(limits.max_entries.get(), 57600);
    assert_eq!(limits.max_cancellations.get(), 128);
    assert_eq!(limits.max_retained_bytes, 5242880);
    assert_eq!(d.definition.plan.weight.get(), 2);
    let (epoch, rights) = d.definition.subjects[&Id::new(31).unwrap()];
    assert_eq!(epoch.get(), 9);
    assert_eq!(
        rights,
        Rights {
            write: true,
            query: false,
            lookup: true,
            cancel: true
        }
    );
    assert_ne!(d.expected, dbs[0].expected);
    assert_eq!(d.expected, d.definition.digest().unwrap());
    assert_eq!(
        dbs[0].expected,
        Cluster::open(&bytes, pin(&bytes)).unwrap().entries[0].1
    );
    let limits = access_limits();
    assert_eq!(limits.tenants.get(), 8);
    assert_eq!(limits.write.outstanding.node.get(), 512);
    assert_eq!(limits.resolution.running.database.get(), 32);
    assert_eq!(limits.query.running.tenant.get(), 64);
}

#[test]
fn malformed_installations_never_issue_a_bundle() {
    for invalid in [
        b"null" as &[u8],
        br#"{"format":1,"format":1,"deployment":1,"databases":[]}"#,
        &vec![0; MAX_SPEC + 1],
    ] {
        assert_eq!(prepare(invalid), Err(Error::Document));
    }
    let mut v = spec();
    v["extra"] = json!(true);
    assert_eq!(issue(&v), Err(Error::Document));
    let mut v = spec();
    v["format"] = json!(2);
    assert_eq!(issue(&v), Err(Error::Document));
    let mut v = spec();
    let row = v["databases"][0].clone();
    v["databases"] = json!([]);
    assert_eq!(issue(&v), Err(Error::Document));
    v["databases"] = Value::Array(vec![row.clone(); 9]);
    assert_eq!(issue(&v), Err(Error::Document));
    v["databases"] = Value::Array(vec![row.clone(); 2]);
    assert_eq!(issue(&v), Err(Error::Definition));
    let m = row["subjects"][0].clone();
    for (field, value, error) in [
        ("owner", json!(4), Error::Definition),
        ("tasks", json!(257), Error::Baseline),
        ("width", json!(17), Error::Definition),
        ("width", json!(0), Error::Document),
        ("subjects", json!([]), Error::Definition),
        (
            "subjects",
            Value::Array(vec![m.clone(); 2]),
            Error::Definition,
        ),
        ("subjects", Value::Array(vec![m; 1025]), Error::Definition),
    ] {
        let mut v = spec();
        v["databases"][0][field] = value;
        assert_eq!(issue(&v), Err(error));
    }
    let wide = spec().to_string().replace(
        "\"deployment\":97",
        &format!("\"deployment\":{}", u128::MAX),
    );
    let bytes = prepare(wide.as_bytes()).unwrap();
    assert_eq!(
        Cluster::open(&bytes, pin(&bytes)).unwrap().deployment(),
        Id::MAX
    );
}

#[test]
fn exact_bytes_and_every_database_witness_are_mandatory() {
    let bytes = issue(&spec()).unwrap();
    let mut altered = bytes.clone();
    altered.push(b' ');
    assert_eq!(
        Cluster::open(&altered, pin(&bytes)).err(),
        Some(Error::Mismatch)
    );
    let original: Value = serde_json::from_slice(&bytes).unwrap();
    let mut v = original.clone();
    v["images"] = json!([]);
    assert_eq!(check(&v).err(), Some(Error::Mismatch));
    let mut v = original.clone();
    let more = v["images"][0].clone();
    v["images"].as_array_mut().unwrap().push(more);
    assert_eq!(check(&v).err(), Some(Error::Mismatch));
    for (field, value, error) in [
        ("expected", json!(vec![0; 32]), Error::Mismatch),
        ("scope", json!(vec![0; 32]), Error::Baseline),
        ("data", json!("n"), Error::Baseline),
        ("data", json!("00"), Error::Mismatch),
    ] {
        let mut v = original.clone();
        v["images"][0][field] = value;
        assert_eq!(check(&v).err(), Some(error));
    }
    let mut v = original;
    v["spec"]["databases"][0]["subjects"][0]["cancel"] = json!(false);
    assert_eq!(check(&v).err(), Some(Error::Mismatch));
}

#[tokio::test(start_paused = true)]
async fn pinned_subject_does_not_survive_expiration_or_other_epochs() {
    let bytes = issue(&spec()).unwrap();
    let cluster = Cluster::open(&bytes, pin(&bytes)).unwrap();
    let token = "aa".repeat(32);
    let grant = json!({
        "deployment":97,"group":46,"group_incarnation":2,"subject":31,"epoch":9,
        "token_sha256":hex::encode(pin(token.as_bytes())),"expires_unix":unix()+200
    });
    let mapping = |v: &Value| cluster.verifier(v.to_string().as_bytes());
    let verify = mapping(&json!([grant])).unwrap();
    let credential = verify(&token).unwrap();
    assert_eq!(credential.scope, cluster.entries[0].0.authority.scope);
    assert_eq!(credential.subject.get(), 31);
    assert_eq!(credential.request_epoch.get(), 9);
    assert_eq!(credential.policy_epoch, 1);
    assert_eq!(credential.acl_version, 1);
    assert!(verify("b").is_none());
    assert!(mapping(&json!([])).unwrap()(&token).is_none());
    let mut expired = grant.clone();
    expired["expires_unix"] = json!(0);
    assert!(mapping(&json!([expired])).unwrap()(&token).is_none());
    assert_eq!(mapping(&json!([grant, grant])).err(), Some(Error::Grant));
    for (name, value) in [
        ("deployment", json!(98)),
        ("group", json!(42)),
        ("group_incarnation", json!(1)),
        ("subject", json!(30)),
        ("epoch", json!(1)),
        ("token_sha256", json!("bad")),
        ("expires_unix", json!(u64::MAX)),
    ] {
        let mut v = grant.clone();
        v[name] = value;
        assert_eq!(mapping(&json!([v])).err(), Some(Error::Grant));
    }
    tokio::time::advance(Duration::from_secs(201)).await;
    assert!(verify(&token).is_none());
}

#[test]
fn same_approved_image_opens_on_three_separate_stores_but_never_auto_recreates() {
    use ahadb_site::{Settings, Site};
    use ahadb_transaction::Identity;
    let bytes = issue(&spec()).unwrap();
    let witness = pin(&bytes);
    let root = tempfile::tempdir().unwrap();
    let mut voters = Vec::new();
    for node in 1..=3 {
        let cluster = Cluster::open(&bytes, witness).unwrap();
        let deployment = cluster.deployment();
        let parent = root.path().join(node.to_string());
        std::fs::create_dir(&parent).unwrap();
        let config = || Settings {
            cursor_key: None,
            identity: Identity {
                deployment,
                node: Id::new(node).unwrap(),
                volume_incarnation: Id::new(100 + node).unwrap(),
            },
            boot: Id::new(200 + node).unwrap(),
            tick_ms: 20.try_into().unwrap(),
            limits: access_limits(),
        };
        let open = |mode| {
            let c = Cluster::open(&bytes, witness).unwrap();
            let credentials = c.verifier(b"[]").unwrap();
            Site::open(config(), c.into_databases(&parent, mode), credentials)
        };
        assert!(open(Open::Fenced).is_err());
        let fresh = open(Open::Create).unwrap();
        assert!(open(Open::Create).is_err());
        drop(fresh);
        let dbs = cluster.into_databases(&parent, Open::Fenced);
        let mut restart = config();
        restart.boot = Id::new(300 + node).unwrap();
        voters.push(Site::open(restart, dbs, Box::new(|_| None)).unwrap());
    }
    assert_eq!(voters.len(), 3);
}

#[test]
fn corrupt_bootstrap_and_independently_malformed_bundle_stop_publication() {
    let input = spec().to_string().into_bytes();
    assert_eq!(
        assemble(&input, &|e| {
            let mut b = e.bootstrap()?;
            b.scope = [0; 32];
            Ok(b)
        }),
        Err(Error::Baseline)
    );
    let bytes = prepare(&input).unwrap();
    let mut b: Bundle = parse(&bytes, MAX_BUNDLE).unwrap();
    b.images.clear();
    assert_eq!(b.issue(), Err(Error::Mismatch));
    let mut v: Value = serde_json::from_slice(&bytes).unwrap();
    v["spec"]["format"] = json!(2);
    assert_eq!(check(&v).err(), Some(Error::Document));
    assert_eq!(check(&json!({})).err(), Some(Error::Document));
    let oversized = vec![0; MAX_BUNDLE + 1];
    assert_eq!(
        Cluster::open(&oversized, pin(&oversized)).err(),
        Some(Error::Document)
    );
}

#[test]
fn advancing_wall_time_and_monotone_time_each_independently_expire_the_same_token() {
    let bytes = issue(&spec()).unwrap();
    let cluster = Cluster::open(&bytes, pin(&bytes)).unwrap();
    assert_eq!(cluster.verifier(b"{}").err(), Some(Error::Document));
    assert_eq!(
        cluster.verifier(&vec![0; MAX_GRANTS + 1]).err(),
        Some(Error::Document)
    );
    let token = "bc".repeat(32);
    let grants = json!([{
        "deployment":97,"group":46,"group_incarnation":2,"subject":31,"epoch":9,
        "token_sha256":hex::encode(pin(token.as_bytes())),"expires_unix":100
    }]);
    let now = tokio::time::Instant::now();
    let clock = UNIX_EPOCH + Duration::from_secs(50);
    let table = cluster
        .grants(grants.to_string().as_bytes(), clock, now)
        .unwrap();
    let ttl = Duration::from_secs(50);
    assert!(credentials::lookup(&table, &token, clock, now).is_some());
    assert!(credentials::lookup(&table, &token, clock + ttl, now).is_none());
    assert!(credentials::lookup(&table, &token, clock, now + ttl).is_none());
}

#[test]
fn versioned_project_spec_binds_the_separate_cursor_secret_and_exact_grants() {
    let v1 = issue(&spec()).unwrap();
    assert!(Cluster::open(&v1, pin(&v1)).unwrap().cursor_pin().is_none());
    let text = std::str::from_utf8(&v1).unwrap();
    assert!(!text.contains("projects") && !text.contains("cursor_sha256"));

    let key = pin(&[73; 32]);
    let mut doc = spec();
    doc["databases"][0]["subjects"][0]["projects"] = json!([200, 201]);
    assert_eq!(issue(&doc), Err(Error::Definition));
    doc["cursor_sha256"] = json!(hex::encode(key));
    assert_eq!(issue(&doc), Err(Error::Document));
    doc["format"] = json!(2);
    let binary = issue(&doc).unwrap();
    let c = Cluster::open(&binary, pin(&binary)).unwrap();
    assert_eq!(c.cursor_pin(), Some(key));
    assert_eq!(c.entries[0].0.projects.len(), 2);
    assert!(
        c.entries[0]
            .0
            .projects
            .contains(&(Id::new(31).unwrap(), Id::new(201).unwrap()))
    );
    let mut candidate: Value = serde_json::from_slice(&binary).unwrap();
    candidate["spec"]["databases"][0]["subjects"][0]["projects"][1] = json!(202);
    assert!(matches!(check(&candidate), Err(Error::Mismatch)));
    let mut empty = spec();
    empty["format"] = json!(2);
    empty["cursor_sha256"] = json!(hex::encode(key));
    assert_eq!(issue(&empty), Err(Error::Definition));
    for invalid in [json!("wrong"), json!("FF".repeat(32)), Value::Null] {
        let mut changed = doc.clone();
        changed["cursor_sha256"] = invalid;
        assert_eq!(issue(&changed), Err(Error::Document));
    }
    for list in [json!([]), json!([1, 1]), json!(vec![2; 4097])] {
        let mut changed = doc.clone();
        changed["databases"][0]["subjects"][0]["projects"] = list;
        assert_eq!(issue(&changed), Err(Error::Definition));
    }
    // Isolate the per-subject error from the deployment-wide nonempty condition.
    let mut mixed = doc.clone();
    let mut peer = mixed["databases"][0]["subjects"][0].clone();
    peer["subject"] = json!(32);
    mixed["databases"][0]["subjects"]
        .as_array_mut()
        .unwrap()
        .push(peer);
    for (count, accepted) in [(0, false), (4094, true), (4095, false)] {
        mixed["databases"][0]["subjects"][1]["projects"] = json!((1..=count).collect::<Vec<_>>());
        if accepted {
            let binary = issue(&mixed).unwrap();
            let checked = Cluster::open(&binary, pin(&binary)).unwrap();
            assert_eq!(
                checked.entries[0].0.projects.len(),
                ahadb_site::MAX_PROJECTS
            );
        } else {
            assert_eq!(issue(&mixed), Err(Error::Definition));
        }
    }
    for invalid in [json!([0]), json!([null]), json!([true]), Value::Null] {
        let mut changed = doc.clone();
        changed["databases"][0]["subjects"][0]["projects"] = invalid;
        assert_eq!(issue(&changed), Err(Error::Document));
    }
}

#[test]
fn content_support_is_individual_canonical_and_sealed_per_database() {
    let mut doc = spec();
    doc["databases"][0]["content"] = json!(true);
    assert_eq!(issue(&doc), Err(Error::Definition));
    doc["databases"][0]["subjects"][0]["projects"] = json!([200]);
    doc["format"] = json!(2);
    doc["cursor_sha256"] = json!(hex::encode(pin(&[88; 32])));
    assert_eq!(issue(&doc), Err(Error::Definition));
    doc["format"] = json!(3);
    let mut second = doc["databases"][0].clone();
    second["group"] = json!(10);
    second["tenant"] = json!(42);
    second.as_object_mut().unwrap().remove("content");
    doc["databases"].as_array_mut().unwrap().push(second);
    let bytes = issue(&doc).unwrap();
    let cluster = Cluster::open(&bytes, pin(&bytes)).unwrap();
    let root = Path::new("/sandbox");
    let db = cluster.into_databases(root, Open::Fenced);
    assert_eq!(db.len(), 2);
    assert_eq!(db[0].path, root.join("10-2"));
    assert!(!db[0].definition.content);
    assert_eq!(db[1].path, root.join("46-2-content-3"));
    assert!(db[1].definition.content);

    let mut rewrapped: Value = serde_json::from_slice(&bytes).unwrap();
    rewrapped["spec"]["format"] = json!(2);
    rewrapped["spec"]["databases"][0]
        .as_object_mut()
        .unwrap()
        .remove("content");
    assert!(matches!(check(&rewrapped), Err(Error::Mismatch)));

    let mut bad = doc.clone();
    bad["databases"][0]["subjects"][0]
        .as_object_mut()
        .unwrap()
        .remove("projects");
    assert_eq!(issue(&bad), Err(Error::Definition));
    bad = doc.clone();
    bad["databases"][0]
        .as_object_mut()
        .unwrap()
        .remove("content");
    assert_eq!(issue(&bad), Err(Error::Definition));
    for invalid in [Value::Null, json!(1), json!("true")] {
        doc["databases"][0]["content"] = invalid;
        assert_eq!(issue(&doc), Err(Error::Document));
    }
    doc["databases"][0]["content"] = json!(false);
    assert_eq!(issue(&doc), Err(Error::Definition));
}

#[test]
fn enrollment_requires_the_exact_bundle_order_members_and_keys() {
    let bytes = issue(&spec()).unwrap();
    let bundle = pin(&bytes);
    let installation = Cluster::open(&bytes, bundle).unwrap();
    let roster = [1u128, 2, 3].map(|n| Identity {
        node: Id::new(n).unwrap(),
        deployment: Id::new(97).unwrap(),
        volume_incarnation: Id::new(400 + n).unwrap(),
    });
    let list = [1u8, 2, 3].map(|n| {
        json!({"node": n, "volume_incarnation":400+u16::from(n),
        "public_key":hex::encode([n;32])})
    });
    let doc = json!({"format":"ahadb.attestation.3","revision":11,"deployment":97,
        "bundle_sha256":hex::encode(bundle), "members":list});
    let parse = |doc: &Value, roster| installation.enrollment(doc.to_string().as_bytes(), roster);
    let enrollment = parse(&doc, roster).unwrap();
    assert_eq!(
        enrollment,
        Enrollment {
            revision: Id::new(11).unwrap(),
            bundle,
            members: roster,
            public_keys: [[1; 32], [2; 32], [3; 32]]
        }
    );
    let mutate = |at: &str, value: Value| {
        let mut changed = doc.clone();
        *changed.pointer_mut(at).unwrap() = value;
        changed
    };
    for (at, value, expected) in [
        ("/format", json!("ahadb.attestation.1"), Error::Document),
        ("/deployment", json!(98), Error::Mismatch),
        ("/revision", json!(0), Error::Document),
        ("/members", json!([]), Error::Document),
        ("/members/0/node", json!(3), Error::Mismatch),
        ("/members/1/volume_incarnation", json!(99), Error::Mismatch),
        (
            "/bundle_sha256",
            json!(hex::encode([17; 32])),
            Error::Mismatch,
        ),
        (
            "/members/1/public_key",
            json!(hex::encode([2; 31])),
            Error::Document,
        ),
        (
            "/members/1/public_key",
            json!(hex::encode([3; 32])),
            Error::Definition,
        ),
        (
            "/members/2/public_key",
            json!(hex::encode([0; 32])),
            Error::Definition,
        ),
    ] {
        assert_eq!(parse(&mutate(at, value), roster), Err(expected));
    }
    let mut changed = roster;
    changed[1].volume_incarnation = changed[0].volume_incarnation;
    assert_eq!(
        parse(
            &mutate("/members/1/volume_incarnation", json!(401)),
            changed
        ),
        Err(Error::Mismatch)
    );
    let mut extra = doc.clone();
    extra["approved_sha256"] = json!(hex::encode(enrollment.digest().unwrap()));
    assert_eq!(parse(&extra, roster), Err(Error::Document));
    extra = doc.clone();
    extra["members"][0]["secret"] = json!("unrecognized");
    assert_eq!(parse(&extra, roster), Err(Error::Document));
    let revision = mutate("/revision", json!(12));
    assert_ne!(
        parse(&revision, roster).unwrap().digest().unwrap(),
        enrollment.digest().unwrap()
    );
    let rebound = mutate("/members/2/public_key", json!(hex::encode([4; 32])));
    assert_ne!(
        parse(&rebound, roster).unwrap().digest().unwrap(),
        enrollment.digest().unwrap()
    );
    let databases = installation.into_attested_databases(Path::new("data"), Open::Fenced);
    assert_eq!(databases[0].path, Path::new("data/attested-46-2"));
}
