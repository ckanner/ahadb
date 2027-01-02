mod support;

#[test]
fn authenticated_rollovers() {
    if std::env::var_os(support::WORKER).is_some() {
        support::worker();
    } else {
        support::scenario();
    }
}
