use bytes::Bytes;
use micro_redis::db::Db;
use micro_redis::frame::{Frame, ParseError};
use micro_redis::server;
use std::io::Cursor;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Helper: Starts the micro-redis server on an ephemeral OS-assigned port
/// and returns the listening SocketAddr, the shared Db instance, and the JoinHandle.
async fn start_test_server() -> (SocketAddr, Arc<Db>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind ephemeral port");
    let addr = listener.local_addr().expect("Failed to get local address");
    let db = Db::new();
    let db_clone = Arc::clone(&db);

    let handle = tokio::spawn(async move {
        server::run(listener, db_clone).await;
    });

    (addr, db, handle)
}

/// Helper: Formats arbitrary byte arguments into a valid RESP2 Array wire format.
fn encode_command(args: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// Helper: Sends raw RESP wire bytes over a TcpStream and reads exactly one Frame response.
async fn send_and_read_frame(stream: &mut TcpStream, wire_bytes: &[u8]) -> Frame {
    stream
        .write_all(wire_bytes)
        .await
        .expect("Failed to write to server");
    stream.flush().await.expect("Failed to flush socket");

    let mut buf = Vec::new();
    let mut temp = [0u8; 1024];

    loop {
        let n = stream
            .read(&mut temp)
            .await
            .expect("Failed to read from server");
        if n == 0 {
            panic!("Server closed connection unexpectedly");
        }
        buf.extend_from_slice(&temp[..n]);

        let mut cursor = Cursor::new(&buf[..]);
        match Frame::parse(&mut cursor) {
            Ok(frame) => return frame,
            Err(ParseError::Incomplete) => continue,
            Err(e) => panic!("Error parsing server response: {:?}", e),
        }
    }
}

/// Helper: Sends raw RESP wire bytes and reads `expected_count` frames (for pipelining).
async fn send_and_read_frames(
    stream: &mut TcpStream,
    wire_bytes: &[u8],
    expected_count: usize,
) -> Vec<Frame> {
    stream
        .write_all(wire_bytes)
        .await
        .expect("Failed to write to server");
    stream.flush().await.expect("Failed to flush socket");

    let mut buf = Vec::new();
    let mut temp = [0u8; 1024];
    let mut frames = Vec::new();

    while frames.len() < expected_count {
        let n = stream
            .read(&mut temp)
            .await
            .expect("Failed to read from server");
        if n == 0 {
            panic!("Server closed connection unexpectedly");
        }
        buf.extend_from_slice(&temp[..n]);

        let mut consumed = 0;
        loop {
            let mut cursor = Cursor::new(&buf[consumed..]);
            match Frame::parse(&mut cursor) {
                Ok(frame) => {
                    let pos = cursor.position() as usize;
                    consumed += pos;
                    frames.push(frame);
                    if frames.len() == expected_count {
                        break;
                    }
                }
                Err(ParseError::Incomplete) => break,
                Err(e) => panic!("Error parsing server response: {:?}", e),
            }
        }
        buf.drain(0..consumed);
    }

    frames
}

// =========================================================================
// Real Server + TCP Connection + LPUSH & RPUSH
// =========================================================================

#[tokio::test]
async fn test_server_and_connection_lpush_single_elements() {
    let (addr, _db, server_handle) = start_test_server().await;
    let mut client = TcpStream::connect(addr).await.expect("Failed to connect");

    // 1. LPUSH mylist "world" -> returns :1
    let cmd1 = encode_command(&[b"LPUSH", b"mylist", b"world"]);
    let resp1 = send_and_read_frame(&mut client, &cmd1).await;
    assert_eq!(resp1, Frame::Integer(1), "Expected length 1 after first LPUSH");

    // 2. LPUSH mylist "hello" -> returns :2
    let cmd2 = encode_command(&[b"LPUSH", b"mylist", b"hello"]);
    let resp2 = send_and_read_frame(&mut client, &cmd2).await;
    assert_eq!(resp2, Frame::Integer(2), "Expected length 2 after second LPUSH");

    // 3. Verify key exists via protocol
    let exists_cmd = encode_command(&[b"EXISTS", b"mylist"]);
    let exists_resp = send_and_read_frame(&mut client, &exists_cmd).await;
    assert_eq!(exists_resp, Frame::Integer(1), "List key should exist");

    // 4. Verify GET returns WRONGTYPE (proves it is stored as a Redis list, not a string)
    let get_cmd = encode_command(&[b"GET", b"mylist"]);
    let get_resp = send_and_read_frame(&mut client, &get_cmd).await;
    assert_eq!(
        get_resp,
        Frame::Error("WRONGTYPE Operation against a key holding the wrong kind of value".to_string())
    );

    server_handle.abort();
}

#[tokio::test]
async fn test_server_and_connection_rpush_single_elements() {
    let (addr, _db, server_handle) = start_test_server().await;
    let mut client = TcpStream::connect(addr).await.expect("Failed to connect");

    // 1. RPUSH myrlist "first" -> returns :1
    let cmd1 = encode_command(&[b"RPUSH", b"myrlist", b"first"]);
    let resp1 = send_and_read_frame(&mut client, &cmd1).await;
    assert_eq!(resp1, Frame::Integer(1), "Expected length 1 after first RPUSH");

    // 2. RPUSH myrlist "second" -> returns :2
    let cmd2 = encode_command(&[b"RPUSH", b"myrlist", b"second"]);
    let resp2 = send_and_read_frame(&mut client, &cmd2).await;
    assert_eq!(resp2, Frame::Integer(2), "Expected length 2 after second RPUSH");

    // 3. Verify key exists
    let exists_cmd = encode_command(&[b"EXISTS", b"myrlist"]);
    let exists_resp = send_and_read_frame(&mut client, &exists_cmd).await;
    assert_eq!(exists_resp, Frame::Integer(1));

    server_handle.abort();
}

#[tokio::test]
async fn test_server_and_connection_combined_lpush_and_rpush() {
    let (addr, _db, server_handle) = start_test_server().await;
    let mut client = TcpStream::connect(addr).await.expect("Failed to connect");

    // Start with RPUSH: "center" -> length 1
    let resp = send_and_read_frame(&mut client, &encode_command(&[b"RPUSH", b"mixlist", b"center"])).await;
    assert_eq!(resp, Frame::Integer(1));

    // LPUSH "left" -> length 2
    let resp = send_and_read_frame(&mut client, &encode_command(&[b"LPUSH", b"mixlist", b"left"])).await;
    assert_eq!(resp, Frame::Integer(2));

    // RPUSH "right" -> length 3
    let resp = send_and_read_frame(&mut client, &encode_command(&[b"RPUSH", b"mixlist", b"right"])).await;
    assert_eq!(resp, Frame::Integer(3));

    server_handle.abort();
}

#[tokio::test]
async fn test_server_and_connection_variadic_lpush_and_rpush() {
    let (addr, _db, server_handle) = start_test_server().await;
    let mut client = TcpStream::connect(addr).await.expect("Failed to connect");

    // LPUSH vlist "a" "b" "c" -> returns :3
    let cmd_lpush = encode_command(&[b"LPUSH", b"vlist", b"a", b"b", b"c"]);
    let resp_lpush = send_and_read_frame(&mut client, &cmd_lpush).await;
    assert_eq!(resp_lpush, Frame::Integer(3));

    // RPUSH vlist "d" "e" -> returns :5
    let cmd_rpush = encode_command(&[b"RPUSH", b"vlist", b"d", b"e"]);
    let resp_rpush = send_and_read_frame(&mut client, &cmd_rpush).await;
    assert_eq!(resp_rpush, Frame::Integer(5));

    server_handle.abort();
}

#[tokio::test]
async fn test_server_and_connection_wrongtype_error() {
    let (addr, _db, server_handle) = start_test_server().await;
    let mut client = TcpStream::connect(addr).await.expect("Failed to connect");

    // 1. SET string_key "foo" -> +OK
    let set_cmd = encode_command(&[b"SET", b"strkey", b"foo"]);
    let set_resp = send_and_read_frame(&mut client, &set_cmd).await;
    assert_eq!(set_resp, Frame::Simple("OK".to_string()));

    // 2. LPUSH to string_key -> returns WRONGTYPE error
    let lpush_cmd = encode_command(&[b"LPUSH", b"strkey", b"bar"]);
    let lpush_resp = send_and_read_frame(&mut client, &lpush_cmd).await;
    assert_eq!(
        lpush_resp,
        Frame::Error("WRONGTYPE Operation against a key holding the wrong kind of value".to_string())
    );

    // 3. RPUSH to string_key -> returns WRONGTYPE error
    let rpush_cmd = encode_command(&[b"RPUSH", b"strkey", b"baz"]);
    let rpush_resp = send_and_read_frame(&mut client, &rpush_cmd).await;
    assert_eq!(
        rpush_resp,
        Frame::Error("WRONGTYPE Operation against a key holding the wrong kind of value".to_string())
    );

    // 4. Verify original string was NOT corrupted
    let get_cmd = encode_command(&[b"GET", b"strkey"]);
    let get_resp = send_and_read_frame(&mut client, &get_cmd).await;
    assert_eq!(get_resp, Frame::Bulk(Bytes::from_static(b"foo")));

    server_handle.abort();
}

#[tokio::test]
async fn test_server_and_connection_wrong_arg_count() {
    let (addr, _db, server_handle) = start_test_server().await;
    let mut client = TcpStream::connect(addr).await.expect("Failed to connect");

    let resp1 = send_and_read_frame(&mut client, &encode_command(&[b"LPUSH"])).await;
    assert_eq!(
        resp1,
        Frame::Error("ERR wrong number of arguments for 'lpush' command".to_string())
    );

    let resp2 = send_and_read_frame(&mut client, &encode_command(&[b"LPUSH", b"mykey"])).await;
    assert_eq!(
        resp2,
        Frame::Error("ERR wrong number of arguments for 'lpush' command".to_string())
    );

    let resp3 = send_and_read_frame(&mut client, &encode_command(&[b"RPUSH"])).await;
    assert_eq!(
        resp3,
        Frame::Error("ERR wrong number of arguments for 'rpush' command".to_string())
    );

    let resp4 = send_and_read_frame(&mut client, &encode_command(&[b"RPUSH", b"mykey"])).await;
    assert_eq!(
        resp4,
        Frame::Error("ERR wrong number of arguments for 'rpush' command".to_string())
    );

    server_handle.abort();
}

#[tokio::test]
async fn test_server_and_connection_case_insensitive() {
    let (addr, _db, server_handle) = start_test_server().await;
    let mut client = TcpStream::connect(addr).await.expect("Failed to connect");

    let resp1 = send_and_read_frame(&mut client, &encode_command(&[b"lpush", b"case_list", b"val1"])).await;
    assert_eq!(resp1, Frame::Integer(1));

    let resp2 = send_and_read_frame(&mut client, &encode_command(&[b"LpUsH", b"case_list", b"val2"])).await;
    assert_eq!(resp2, Frame::Integer(2));

    let resp3 = send_and_read_frame(&mut client, &encode_command(&[b"rpush", b"case_list", b"val3"])).await;
    assert_eq!(resp3, Frame::Integer(3));

    let resp4 = send_and_read_frame(&mut client, &encode_command(&[b"RpUsH", b"case_list", b"val4"])).await;
    assert_eq!(resp4, Frame::Integer(4));

    server_handle.abort();
}

#[tokio::test]
async fn test_server_and_connection_binary_safety() {
    let (addr, _db, server_handle) = start_test_server().await;
    let mut client = TcpStream::connect(addr).await.expect("Failed to connect");

    let key = b"bin\x00list";
    let val1 = b"hello\r\nworld";
    let val2 = b"\x00\xFF\xFE\x01\x02";

    let resp1 = send_and_read_frame(&mut client, &encode_command(&[b"LPUSH", key, val1])).await;
    assert_eq!(resp1, Frame::Integer(1));

    let resp2 = send_and_read_frame(&mut client, &encode_command(&[b"RPUSH", key, val2])).await;
    assert_eq!(resp2, Frame::Integer(2));

    let exists_resp = send_and_read_frame(&mut client, &encode_command(&[b"EXISTS", key])).await;
    assert_eq!(exists_resp, Frame::Integer(1));

    server_handle.abort();
}

#[tokio::test]
async fn test_server_and_connection_pipelining() {
    let (addr, _db, server_handle) = start_test_server().await;
    let mut client = TcpStream::connect(addr).await.expect("Failed to connect");

    let mut batch = Vec::new();
    batch.extend(encode_command(&[b"LPUSH", b"pipelist", b"a"]));
    batch.extend(encode_command(&[b"RPUSH", b"pipelist", b"b"]));
    batch.extend(encode_command(&[b"LPUSH", b"pipelist", b"c"]));

    let responses = send_and_read_frames(&mut client, &batch, 3).await;
    assert_eq!(responses.len(), 3);
    assert_eq!(responses[0], Frame::Integer(1));
    assert_eq!(responses[1], Frame::Integer(2));
    assert_eq!(responses[2], Frame::Integer(3));

    server_handle.abort();
}

#[tokio::test]
async fn test_server_and_connection_multiple_concurrent_clients() {
    let (addr, _db, server_handle) = start_test_server().await;

    let mut handles = Vec::new();
    let num_clients = 5;
    let pushes_per_client = 10;

    for client_id in 0..num_clients {
        let server_addr = addr;
        let handle = tokio::spawn(async move {
            let mut client = TcpStream::connect(server_addr).await.expect("Client connect failed");
            for i in 0..pushes_per_client {
                let val = format!("client_{}_msg_{}", client_id, i);
                let cmd = encode_command(&[b"RPUSH", b"concurrent_list", val.as_bytes()]);
                let resp = send_and_read_frame(&mut client, &cmd).await;
                match resp {
                    Frame::Integer(len) => assert!(len > 0),
                    other => panic!("Unexpected response: {:?}", other),
                }
            }
        });
        handles.push(handle);
    }

    for handle in handles {
        handle.await.expect("Client task failed");
    }

    // Connect a verification client to check the final state
    let mut verify_client = TcpStream::connect(addr).await.expect("Client connect failed");
    let resp = send_and_read_frame(&mut verify_client, &encode_command(&[b"RPUSH", b"concurrent_list", b"final_check"])).await;
    // 50 pushes + 1 = 51
    assert_eq!(resp, Frame::Integer((num_clients * pushes_per_client + 1) as i64));

    server_handle.abort();
}

#[tokio::test]
async fn test_server_and_connection_database_isolation() {
    let (addr, _db, server_handle) = start_test_server().await;

    // Client 1: selects DB 2 and pushes to "isolist"
    let mut client1 = TcpStream::connect(addr).await.unwrap();
    let select_resp = send_and_read_frame(&mut client1, &encode_command(&[b"SELECT", b"2"])).await;
    assert_eq!(select_resp, Frame::Simple("OK".to_string()));

    let lpush_resp = send_and_read_frame(&mut client1, &encode_command(&[b"LPUSH", b"isolist", b"val_in_db_2"])).await;
    assert_eq!(lpush_resp, Frame::Integer(1));

    // Client 2: defaults to DB 0, checks if "isolist" exists
    let mut client2 = TcpStream::connect(addr).await.unwrap();
    let exists_resp = send_and_read_frame(&mut client2, &encode_command(&[b"EXISTS", b"isolist"])).await;
    assert_eq!(exists_resp, Frame::Integer(0), "DB 0 should not contain key from DB 2");

    // Client 1: verifies "isolist" exists in DB 2
    let exists_resp1 = send_and_read_frame(&mut client1, &encode_command(&[b"EXISTS", b"isolist"])).await;
    assert_eq!(exists_resp1, Frame::Integer(1), "DB 2 should contain key");

    server_handle.abort();
}
