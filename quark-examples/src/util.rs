//! Small utilities shared by the example programs.

/// Grab an ephemeral TCP port by binding `127.0.0.1:0` and dropping the
/// listener; the returned port is used for the in-process tonic servers.
pub fn get_free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}
