use bytes::Bytes;
use micro_redis::cmd::command::Command;
use micro_redis::db::Db;
use micro_redis::frame::{Frame, ParseError};
use std::io::Cursor;

/// Helper: Parses RESP wire bytes into a Frame, converts to Command, and executes it with default is_new_session = true.
async fn execute_wire_command(wire_bytes: &[u8], db: &Db, current_db: &mut usize) -> Result<Frame, String> {
    execute_wire_command_with_session(wire_bytes, db, current_db, true).await
}

/// Helper: Parses RESP wire bytes into a Frame, converts to Command, and executes it with explicit is_new_session flag.
async fn execute_wire_command_with_session(
    wire_bytes: &[u8],
    db: &Db,
    current_db: &mut usize,
    is_new_session: bool,
) -> Result<Frame, String> {
    let mut cursor = Cursor::new(wire_bytes);
    let frame = Frame::parse(&mut cursor)
        .map_err(|e| format!("Frame parse error: {:?}", e))?;
    let command = Command::from_frame(frame)?;
    Ok(command.execute(db, current_db, is_new_session).await)
}

// ==========================================
// PING Command Tests
// ==========================================

#[tokio::test]
async fn test_ping_raw_crlf_does_not_work_in_resp() {
    // Checking whether raw "PING\r\n" works directly:
    // In RESP2 protocol, commands must be sent as RESP Arrays, e.g. *1\r\n$4\r\nPING\r\n.
    // Raw "PING\r\n" starts with 'P' (byte 0x50), which is not a valid RESP type indicator byte.
    let mut cursor = Cursor::new(&b"PING\r\n"[..]);
    let parse_result = Frame::parse(&mut cursor);

    assert_eq!(
        parse_result,
        Err(ParseError::Malformed("Unknown RESP type byte".to_string())),
        "Raw PING\\r\\n should fail Frame::parse because 'P' is not a valid RESP prefix byte"
    );
}

#[tokio::test]
async fn test_ping_simple_string_frame_rejected_by_command() {
    // Even if sent as a simple string +PING\r\n, Command::from_frame requires an Array
    let mut cursor = Cursor::new(&b"+PING\r\n"[..]);
    let frame = Frame::parse(&mut cursor).expect("should parse as Frame::Simple");
    let cmd_result = Command::from_frame(frame);

    assert_eq!(
        cmd_result.err(),
        Some("ERR Protocol error: expected array".to_string())
    );
}

#[tokio::test]
async fn test_ping_resp_no_args() {
    // Valid standard RESP command: *1\r\n$4\r\nPING\r\n
    let db = Db::new();
    let mut current_db = 0;

    let wire = b"*1\r\n$4\r\nPING\r\n";
    let resp = execute_wire_command(wire, &db, &mut current_db).await.unwrap();

    assert_eq!(resp, Frame::Simple("PONG".to_string()));
}

#[tokio::test]
async fn test_ping_resp_with_message() {
    // Valid RESP PING with message argument: *2\r\n$4\r\nPING\r\n$11\r\nhello world\r\n
    let db = Db::new();
    let mut current_db = 0;

    let wire = b"*2\r\n$4\r\nPING\r\n$11\r\nhello world\r\n";
    let resp = execute_wire_command(wire, &db, &mut current_db).await.unwrap();

    assert_eq!(resp, Frame::Bulk(Bytes::from("hello world")));
}

#[tokio::test]
async fn test_ping_case_insensitive() {
    // Commands should be case-insensitive: "ping", "PiNg"
    let db = Db::new();
    let mut current_db = 0;

    let wire = b"*1\r\n$4\r\nping\r\n";
    let resp = execute_wire_command(wire, &db, &mut current_db).await.unwrap();
    assert_eq!(resp, Frame::Simple("PONG".to_string()));

    let wire2 = b"*1\r\n$4\r\nPiNg\r\n";
    let resp2 = execute_wire_command(wire2, &db, &mut current_db).await.unwrap();
    assert_eq!(resp2, Frame::Simple("PONG".to_string()));
}

// ==========================================
// SET & GET Command Tests
// ==========================================

#[tokio::test]
async fn test_set_and_get() {
    let db = Db::new();
    let mut current_db = 0;

    // SET mykey myvalue -> +OK
    let set_wire = b"*3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$7\r\nmyvalue\r\n";
    let set_resp = execute_wire_command(set_wire, &db, &mut current_db).await.unwrap();
    assert_eq!(set_resp, Frame::Simple("OK".to_string()));

    // GET mykey -> $7\r\nmyvalue\r\n (Frame::Bulk)
    let get_wire = b"*2\r\n$3\r\nGET\r\n$5\r\nmykey\r\n";
    let get_resp = execute_wire_command(get_wire, &db, &mut current_db).await.unwrap();
    assert_eq!(get_resp, Frame::Bulk(Bytes::from("myvalue")));
}

#[tokio::test]
async fn test_get_nonexistent_key() {
    let db = Db::new();
    let mut current_db = 0;

    // GET key_not_here -> Frame::Null (RESP $-1\r\n)
    let get_wire = b"*2\r\n$3\r\nGET\r\n$12\r\nkey_not_here\r\n";
    let get_resp = execute_wire_command(get_wire, &db, &mut current_db).await.unwrap();
    assert_eq!(get_resp, Frame::Null);
}

#[tokio::test]
async fn test_set_binary_safety() {
    let db = Db::new();
    let mut current_db = 0;

    // Binary key and value with null bytes, 0xFF, etc.
    let bin_key = Bytes::from_static(&[0x00, 0x01, 0xFF, 0xFE]);
    let bin_val = Bytes::from_static(&[0xDE, 0xAD, 0xBE, 0xEF, 0x00]);

    let frame = Frame::Array(vec![
        Frame::Bulk(Bytes::from("SET")),
        Frame::Bulk(bin_key.clone()),
        Frame::Bulk(bin_val.clone()),
    ]);
    let cmd = Command::from_frame(frame).unwrap();
    let resp = cmd.execute(&db, &mut current_db, true).await;
    assert_eq!(resp, Frame::Simple("OK".to_string()));

    let get_frame = Frame::Array(vec![
        Frame::Bulk(Bytes::from("GET")),
        Frame::Bulk(bin_key),
    ]);
    let get_cmd = Command::from_frame(get_frame).unwrap();
    let get_resp = get_cmd.execute(&db, &mut current_db, true).await;
    assert_eq!(get_resp, Frame::Bulk(bin_val));
}

#[tokio::test]
async fn test_set_and_get_missing_args() {
    let db = Db::new();
    let mut current_db = 0;

    // SET with only 1 argument (missing value)
    let set_wire = b"*2\r\n$3\r\nSET\r\n$3\r\nfoo\r\n";
    let err = execute_wire_command(set_wire, &db, &mut current_db).await.unwrap_err();
    assert_eq!(err, "ERR wrong number of arguments for 'set' command");

    // GET with no arguments
    let get_wire = b"*1\r\n$3\r\nGET\r\n";
    let err2 = execute_wire_command(get_wire, &db, &mut current_db).await.unwrap_err();
    assert_eq!(err2, "ERR wrong number of arguments for 'get' command");
}

// ==========================================
// EXISTS Command Tests
// ==========================================

#[tokio::test]
async fn test_exists_command() {
    let db = Db::new();
    let mut current_db = 0;

    // Check non-existing key
    let exists_wire1 = b"*2\r\n$6\r\nEXISTS\r\n$2\r\nk1\r\n";
    let resp1 = execute_wire_command(exists_wire1, &db, &mut current_db).await.unwrap();
    assert_eq!(resp1, Frame::Integer(0));

    // Set k1 and k2
    let set1 = b"*3\r\n$3\r\nSET\r\n$2\r\nk1\r\n$2\r\nv1\r\n";
    execute_wire_command(set1, &db, &mut current_db).await.unwrap();
    let set2 = b"*3\r\n$3\r\nSET\r\n$2\r\nk2\r\n$2\r\nv2\r\n";
    execute_wire_command(set2, &db, &mut current_db).await.unwrap();

    // EXISTS k1 -> 1
    let exists_wire2 = b"*2\r\n$6\r\nEXISTS\r\n$2\r\nk1\r\n";
    let resp2 = execute_wire_command(exists_wire2, &db, &mut current_db).await.unwrap();
    assert_eq!(resp2, Frame::Integer(1));

    // Multiple keys: EXISTS k1 k2 k3 (k3 doesn't exist) -> 2
    let exists_multi = b"*4\r\n$6\r\nEXISTS\r\n$2\r\nk1\r\n$2\r\nk2\r\n$2\r\nk3\r\n";
    let resp3 = execute_wire_command(exists_multi, &db, &mut current_db).await.unwrap();
    assert_eq!(resp3, Frame::Integer(2));
}

#[tokio::test]
async fn test_exists_missing_arg() {
    let db = Db::new();
    let mut current_db = 0;

    let wire = b"*1\r\n$6\r\nEXISTS\r\n";
    let err = execute_wire_command(wire, &db, &mut current_db).await.unwrap_err();
    assert_eq!(err, "ERR wrong number of arguments for 'exists' command");
}

// ==========================================
// SELECT Command & Database Isolation Tests
// ==========================================

#[tokio::test]
async fn test_select_and_isolation() {
    let db = Db::new();
    let mut current_db = 0;

    // Set "foo" in default database (DB 0)
    let set_db0 = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$7\r\ndb0_val\r\n";
    execute_wire_command(set_db0, &db, &mut current_db).await.unwrap();

    // SELECT 1
    let select_1 = b"*2\r\n$6\r\nSELECT\r\n$1\r\n1\r\n";
    let sel_resp = execute_wire_command(select_1, &db, &mut current_db).await.unwrap();
    assert_eq!(sel_resp, Frame::Simple("OK".to_string()));
    assert_eq!(current_db, 1);

    // In DB 1, "foo" should not exist
    let get_db1 = b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n";
    let get_resp = execute_wire_command(get_db1, &db, &mut current_db).await.unwrap();
    assert_eq!(get_resp, Frame::Null);

    // Set "foo" in DB 1 to a different value
    let set_db1 = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$7\r\ndb1_val\r\n";
    execute_wire_command(set_db1, &db, &mut current_db).await.unwrap();

    // Switch back to DB 0
    let select_0 = b"*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n";
    execute_wire_command(select_0, &db, &mut current_db).await.unwrap();
    assert_eq!(current_db, 0);

    // In DB 0, "foo" should still be "db0_val"
    let get_db0 = b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n";
    let get_resp0 = execute_wire_command(get_db0, &db, &mut current_db).await.unwrap();
    assert_eq!(get_resp0, Frame::Bulk(Bytes::from("db0_val")));
}

#[tokio::test]
async fn test_select_boundary_and_errors() {
    let db = Db::new();
    let mut current_db = 0;

    // SELECT 15 (maximum valid database index 0-15)
    let select_15 = b"*2\r\n$6\r\nSELECT\r\n$2\r\n15\r\n";
    let resp = execute_wire_command(select_15, &db, &mut current_db).await.unwrap();
    assert_eq!(resp, Frame::Simple("OK".to_string()));
    assert_eq!(current_db, 15);

    // SELECT 16 (out of range) -> returns Frame::Error
    let select_16 = b"*2\r\n$6\r\nSELECT\r\n$2\r\n16\r\n";
    let resp_err = execute_wire_command(select_16, &db, &mut current_db).await.unwrap();
    assert_eq!(resp_err, Frame::Error("ERR DB index is out of range".to_string()));

    // SELECT with invalid number "abc"
    let select_invalid = b"*2\r\n$6\r\nSELECT\r\n$3\r\nabc\r\n";
    let err = execute_wire_command(select_invalid, &db, &mut current_db).await.unwrap_err();
    assert_eq!(err, "ERR invalid DB index");
}

#[tokio::test]
async fn test_select_rejected_when_not_new_session() {
    let db = Db::new();
    let mut current_db = 0;

    let wire = b"*2\r\n$6\r\nSELECT\r\n$1\r\n1\r\n";

    // When is_new_session is false, SELECT should return Error instead of Ok
    let resp = execute_wire_command_with_session(wire, &db, &mut current_db, false)
        .await
        .unwrap();

    assert_eq!(
        resp,
        Frame::Error("ERR SELECT command is only allowed at the start of a session".to_string()),
        "SELECT should return an Error frame if it is not a new session"
    );
    // current_db must remain unchanged
    assert_eq!(current_db, 0);
}

#[tokio::test]
async fn test_select_session_lifecycle() {
    let db = Db::new();
    let mut current_db = 0;
    let mut is_new_session = true;

    // 1. Initial SELECT 3 succeeds because is_new_session is true
    let select_3 = b"*2\r\n$6\r\nSELECT\r\n$1\r\n3\r\n";
    let resp = execute_wire_command_with_session(select_3, &db, &mut current_db, is_new_session)
        .await
        .unwrap();
    assert_eq!(resp, Frame::Simple("OK".to_string()));
    assert_eq!(current_db, 3);

    // Transition session: subsequent commands are not a new session
    is_new_session = false;

    // 2. Second SELECT 5 fails because is_new_session is false
    let select_5 = b"*2\r\n$6\r\nSELECT\r\n$1\r\n5\r\n";
    let resp_after = execute_wire_command_with_session(select_5, &db, &mut current_db, is_new_session)
        .await
        .unwrap();
    assert_eq!(
        resp_after,
        Frame::Error("ERR SELECT command is only allowed at the start of a session".to_string())
    );
    // Database index remains unchanged
    assert_eq!(current_db, 3);
}

// ==========================================
// Unknown Command Tests
// ==========================================

#[tokio::test]
async fn test_unknown_command() {
    let db = Db::new();
    let mut current_db = 0;

    let wire = b"*1\r\n$7\r\nUNKNOWN\r\n";
    let resp = execute_wire_command(wire, &db, &mut current_db).await.unwrap();
    assert_eq!(resp, Frame::Error("ERR unknown command 'UNKNOWN'".to_string()));
}


#[tokio::test]
async fn test_set_rejects_extra_arguments() {
    let db = Db::new();
    let mut current_db = 0;

    // SET mykey myvalue EX 10 (4 arguments instead of 2)
    let set_wire = b"*5\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$7\r\nmyvalue\r\n$2\r\nEX\r\n$2\r\n10\r\n";
    let err = execute_wire_command(set_wire, &db, &mut current_db).await.unwrap_err();
    
    assert_eq!(err, "ERR syntax error");
}