mod support;

#[test]
fn lagging_voter() {
    if std::env::var_os(support::WORKER).is_some() {
        support::worker();
    } else {
        support::scenario();
    }
}
