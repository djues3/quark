//! Small utilities shared by the in-process test harness.

/// Grab an ephemeral TCP port by binding `127.0.0.1:0` and dropping the
/// listener; the returned port is used for the in-process tonic servers.
pub fn get_free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Idempotent `tracing_subscriber` initialisation, safe to call at the start
/// of every test (and example).
pub fn init_tracing() {
    let _ = tracing_subscriber::fmt::try_init();
}
