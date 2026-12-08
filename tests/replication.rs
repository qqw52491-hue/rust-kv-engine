use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(5);

struct Node(Child);

impl Node {
    fn start(address: SocketAddr, aof: &Path, primary: Option<SocketAddr>) -> Self {
        Self::spawn(address, aof, primary, &[])
    }

    fn spawn(address: SocketAddr, aof: &Path, primary: Option<SocketAddr>, args: &[&str]) -> Self {
        Self(
            Command::new(env!("CARGO_BIN_EXE_kv"))
                .args(args)
                .env("SERVER_ADDR", address.to_string())
                .env("METRICS_ADDR", "127.0.0.1:0")
                .env("AOF_FILE_PATH", aof)
                .env("AOF_FSYNC", "EverySec")
                .env(
                    "REPLICA_OF",
                    primary.map_or_else(String::new, |addr| addr.to_string()),
                )
                .env("NUM_SHARDS", "4")
                .env("LUA_WORKER_COUNT", "1")
                .env("LUA_VM_POOL_SIZE", "50")
                .env("LUA_QUEUE_DEPTH", "16")
                .env("TOKIO_WORKER_THREADS", "2")
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        )
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "rust-kv-replication-{}-{:016x}",
            std::process::id(),
            rand::random::<u64>(),
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn resp(args: &[&str]) -> Vec<u8> {
    let mut bytes = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        bytes.extend(format!("${}\r\n{}\r\n", arg.len(), arg).bytes());
    }
    bytes
}

fn connect(address: SocketAddr) -> io::Result<TcpStream> {
    let socket = TcpStream::connect_timeout(&address, TIMEOUT)?;
    socket.set_read_timeout(Some(TIMEOUT))?;
    socket.set_write_timeout(Some(TIMEOUT))?;
    socket.set_nodelay(true)?;
    Ok(socket)
}

fn read_bytes(reader: &mut impl Read, size: usize) -> Vec<u8> {
    let mut buf = vec![0; size];
    reader.read_exact(&mut buf).unwrap();
    buf
}

fn command(address: SocketAddr, args: &[&str], expected: &[u8]) {
    let mut socket = connect(address).unwrap();
    socket.write_all(&resp(args)).unwrap();
    assert_eq!(
        read_bytes(&mut socket, expected.len()),
        expected,
        "{args:?}"
    );
}

fn wait_for(address: SocketAddr, args: &[&str], expected: &[u8]) {
    let deadline = Instant::now() + TIMEOUT;
    let mut received = vec![0; expected.len()];
    loop {
        if let Ok(mut socket) = connect(address) {
            socket
                .set_read_timeout(Some(Duration::from_millis(100)))
                .unwrap();
            socket.write_all(&resp(args)).unwrap();
            if socket.read_exact(&mut received).is_ok() && received == expected {
                return;
            }
        }
        assert!(
            Instant::now() < deadline,
            "{args:?}, expected {expected:?}, received {received:?}"
        );
        sleep(Duration::from_millis(20));
    }
}

fn accept_replica(listener: &TcpListener, request: &[u8]) -> TcpStream {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        match listener.accept() {
            Ok((mut socket, _)) => {
                socket.set_read_timeout(Some(TIMEOUT)).unwrap();
                socket.set_write_timeout(Some(TIMEOUT)).unwrap();
                socket.set_nodelay(true).unwrap();
                assert_eq!(read_bytes(&mut socket, request.len()), request);
                return socket;
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < deadline, "replica did not connect");
                sleep(Duration::from_millis(20));
            }
            Err(error) => panic!("accepting replica: {error}"),
        }
    }
}

fn upstream(address: SocketAddr, request: &[u8]) -> (BufReader<TcpStream>, String) {
    let mut socket = BufReader::new(connect(address).unwrap());
    socket.get_mut().write_all(&request[..15]).unwrap();
    socket.get_mut().write_all(&request[15..]).unwrap();
    let mut header = String::new();
    socket.read_line(&mut header).unwrap();
    (socket, header)
}

fn forward(upstream: &mut impl Read, replica: &mut TcpStream, expected: &[u8]) {
    let bytes = read_bytes(upstream, expected.len());
    assert_eq!(bytes, expected);
    replica.write_all(&bytes).unwrap();
}

fn replica_journal(aof: &Path) -> PathBuf {
    aof.with_extension("aof.replica.aof")
}

#[test]
fn replica_replays_parallel_sets_in_order_around_a_transaction() {
    let dir = TestDir::new();
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    upstream.set_nonblocking(true).unwrap();
    let port = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = port.local_addr().unwrap();
    let aof = dir.0.join("replica.aof");
    drop(port);
    let _replica = Node::start(address, &aof, Some(upstream.local_addr().unwrap()));
    let mut connection = accept_replica(&upstream, &resp(&["PSYNC", "?", "0"]));
    connection.write_all(b"+FULLRESYNC history 0\r\n").unwrap();

    let other_shard = (0..)
        .map(|index| format!("other-{index}"))
        .find(|key| fxhash::hash(key) % 4 != fxhash::hash("counter") % 4)
        .unwrap();
    let mut bytes = Vec::new();
    for value in 0..12 {
        let value = value.to_string();
        bytes.extend(resp(&["SET", "counter", &value]));
        bytes.extend(resp(&["SET", &other_shard, &value]));
        bytes.extend(resp(&["SET", "removed", &value]));
    }
    for record in [
        resp(&["MULTI"]),
        resp(&["SET", "counter", "40"]),
        resp(&["INCR", &other_shard]),
        resp(&["DEL", "removed"]),
        resp(&["EXEC"]),
        resp(&["SET", "counter", "50"]),
        resp(&["INCRBY", "counter", "2"]),
        resp(&["SET", "expired", "value", "PXAT", "1"]),
        resp(&["SET", "finished", "yes"]),
    ] {
        bytes.extend(record);
    }
    connection.write_all(&bytes).unwrap();

    wait_for(address, &["GET", "finished"], b"$3\r\nyes\r\n");
    command(
        address,
        &["MGET", "counter", &other_shard, "removed", "expired"],
        b"*4\r\n$2\r\n52\r\n$2\r\n12\r\n$-1\r\n$-1\r\n",
    );
    assert_eq!(std::fs::read(replica_journal(&aof)).unwrap(), bytes);
}

#[test]
fn replica_drains_complete_batches_before_resuming() {
    let dir = TestDir::new();
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    upstream.set_nonblocking(true).unwrap();
    let port = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = port.local_addr().unwrap();
    let aof = dir.0.join("replica.aof");
    drop(port);
    let _replica = Node::start(address, &aof, Some(upstream.local_addr().unwrap()));
    let mut connection = accept_replica(&upstream, &resp(&["PSYNC", "?", "0"]));
    connection.write_all(b"+FULLRESYNC history 0\r\n").unwrap();

    let mut committed = resp(&["SET", "counter", "value"]).repeat(24_000);
    committed.extend(resp(&["INCR", "visits"]));
    let partial = [resp(&["MULTI"]), resp(&["INCR", "visits"])].concat();
    connection.write_all(&committed).unwrap();
    connection.write_all(&partial).unwrap();
    drop(connection);

    let offset = committed.len().to_string();
    let mut connection = accept_replica(&upstream, &resp(&["PSYNC", "history", &offset]));
    command(address, &["GET", "visits"], b"$1\r\n1\r\n");
    assert_eq!(std::fs::read(replica_journal(&aof)).unwrap(), committed);

    connection
        .write_all(format!("+CONTINUE history {offset}\r\n").as_bytes())
        .unwrap();
    let backlog = [partial, resp(&["EXEC"]), resp(&["SET", "finished", "yes"])].concat();
    connection.write_all(&backlog).unwrap();
    wait_for(address, &["GET", "finished"], b"$3\r\nyes\r\n");
    command(address, &["GET", "visits"], b"$1\r\n2\r\n");
    committed.extend(backlog);
    assert_eq!(std::fs::read(replica_journal(&aof)).unwrap(), committed);
}

#[test]
fn replica_resumes_at_the_last_applied_aof_record() {
    let dir = TestDir::new();
    let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    proxy.set_nonblocking(true).unwrap();
    let primary_port = TcpListener::bind("127.0.0.1:0").unwrap();
    let replica_port = TcpListener::bind("127.0.0.1:0").unwrap();
    let primary_addr = primary_port.local_addr().unwrap();
    let replica_addr = replica_port.local_addr().unwrap();
    drop(primary_port);
    let primary = Node::start(primary_addr, &dir.0.join("primary.aof"), None);
    wait_for(primary_addr, &["PING"], b"+PONG\r\n");

    let initial_set = ["SET", "shared", "PSYNC"];
    command(primary_addr, &initial_set, b"+OK\r\n");
    drop(replica_port);
    let replica_file = dir.0.join("replica.aof");
    let _replica = Node::start(
        replica_addr,
        &replica_file,
        Some(proxy.local_addr().unwrap()),
    );

    let request = resp(&["PSYNC", "?", "0"]);
    let mut downstream = accept_replica(&proxy, &request);
    wait_for(
        replica_addr,
        &["GET", "shared"],
        b"-LOADING replica is synchronizing\r\n",
    );
    let initial = resp(&initial_set);
    let deadline = Instant::now() + TIMEOUT;
    let (mut stream, header) = loop {
        let (stream, header) = upstream(primary_addr, &request);
        let fields: Vec<_> = header.split_ascii_whitespace().collect();
        assert_eq!(fields[0], "+FULLRESYNC");
        if fields[2].parse::<usize>().unwrap() == initial.len() {
            break (stream, header);
        }
        assert!(Instant::now() < deadline, "primary did not publish its AOF");
        sleep(Duration::from_millis(20));
    };
    let id = header.split_ascii_whitespace().nth(1).unwrap();
    downstream.write_all(header.as_bytes()).unwrap();
    command(
        replica_addr,
        &["GET", "shared"],
        b"-LOADING replica is synchronizing\r\n",
    );
    forward(&mut stream, &mut downstream, &initial);
    wait_for(replica_addr, &["GET", "shared"], b"$5\r\nPSYNC\r\n");
    command(
        replica_addr,
        &["SET", "shared", "local"],
        b"-READONLY replica accepts only reads\r\n",
    );

    let live_set = ["SET", "shared", "set"];
    let live_mset = ["MSET", "shared", "mset", "other", "old"];
    command(primary_addr, &live_set, b"+OK\r\n");
    command(primary_addr, &live_mset, b"+OK\r\n");
    let live = [resp(&live_set), resp(&live_mset)].concat();
    forward(&mut stream, &mut downstream, &live);
    wait_for(
        replica_addr,
        &["MGET", "shared", "other"],
        b"*2\r\n$4\r\nmset\r\n$3\r\nold\r\n",
    );

    let lua = "local v = redis.call('GET', KEYS[1]); redis.call('SET', KEYS[1], v .. '-lua'); redis.call('SET', KEYS[2], 'lua'); return 'ok'";
    command(
        primary_addr,
        &["EVAL", lua, "2", "shared", "other"],
        b"$2\r\nok\r\n",
    );
    let partial = [resp(&["MULTI"]), resp(&["SET", "shared", "mset-lua"])].concat();
    let last_lua_write = resp(&["SET", "other", "lua"]);
    forward(&mut stream, &mut downstream, &partial);
    forward(&mut stream, &mut downstream, &last_lua_write[..10]);
    sleep(Duration::from_millis(50));
    command(
        replica_addr,
        &["MGET", "shared", "other"],
        b"*2\r\n$4\r\nmset\r\n$3\r\nold\r\n",
    );
    assert_eq!(
        std::fs::read(replica_journal(&replica_file)).unwrap(),
        [initial.as_slice(), live.as_slice()].concat(),
    );
    downstream.shutdown(Shutdown::Both).unwrap();
    drop(downstream);
    drop(stream);

    // These commands complete while the replica has no upstream connection.
    let offline_set = ["SET", "offline", "yes"];
    let offline_mset = ["MSET", "other", "latest", "second", "also"];
    command(primary_addr, &offline_set, b"+OK\r\n");
    command(primary_addr, &offline_mset, b"+OK\r\n");
    let offline_incr = ["INCRBY", "visits", "5"];
    let offline_del = ["DEL", "second", "absent", "second"];
    command(primary_addr, &offline_incr, b":5\r\n");
    command(primary_addr, &offline_del, b":1\r\n");
    command(replica_addr, &["GET", "offline"], b"$-1\r\n");

    let offset = (initial.len() + live.len()).to_string();
    let request = resp(&["PSYNC", id, &offset]);
    let mut downstream = accept_replica(&proxy, &request);
    let (mut stream, header) = upstream(primary_addr, &request);
    assert_eq!(header, format!("+CONTINUE {id} {offset}\r\n"));
    downstream.write_all(header.as_bytes()).unwrap();
    let backlog = [
        partial,
        last_lua_write,
        resp(&["EXEC"]),
        resp(&offline_set),
        resp(&offline_mset),
        resp(&["SET", "visits", "5"]),
        resp(&offline_del),
    ]
    .concat();
    forward(&mut stream, &mut downstream, &backlog);
    wait_for(
        replica_addr,
        &["MGET", "shared", "other", "offline", "second", "visits"],
        b"*5\r\n$8\r\nmset-lua\r\n$6\r\nlatest\r\n$3\r\nyes\r\n$-1\r\n$1\r\n5\r\n",
    );
    command(replica_addr, &["TTL", "second"], b":-2\r\n");
    command(replica_addr, &["TTL", "visits"], b":-1\r\n");

    let after = ["SET", "shared", "after"];
    command(primary_addr, &after, b"+OK\r\n");
    forward(&mut stream, &mut downstream, &resp(&after));
    wait_for(replica_addr, &["GET", "shared"], b"$5\r\nafter\r\n");
    assert!(!replica_file.exists());

    // A different primary history forces a full sync and replaces stale data.
    downstream.shutdown(Shutdown::Both).unwrap();
    drop(downstream);
    drop(stream);
    drop(primary);
    let _replacement = Node::start(primary_addr, &dir.0.join("replacement.aof"), None);
    wait_for(primary_addr, &["PING"], b"+PONG\r\n");
    let replacement = ["SET", "fresh", "new"];
    command(primary_addr, &replacement, b"+OK\r\n");

    let offset = (initial.len() + live.len() + backlog.len() + resp(&after).len()).to_string();
    let request = resp(&["PSYNC", id, &offset]);
    let mut downstream = accept_replica(&proxy, &request);
    let (mut stream, header) = upstream(primary_addr, &request);
    let fields: Vec<_> = header.split_ascii_whitespace().collect();
    assert_eq!(fields[0], "+FULLRESYNC");
    assert_ne!(fields[1], id);
    downstream.write_all(header.as_bytes()).unwrap();
    forward(&mut stream, &mut downstream, &resp(&replacement));
    wait_for(
        replica_addr,
        &["MGET", "fresh", "shared"],
        b"*2\r\n$3\r\nnew\r\n$-1\r\n",
    );
}

#[test]
fn replica_can_take_writes_after_a_crash_and_restart() {
    let dir = TestDir::new();
    let primary_port = TcpListener::bind("127.0.0.1:0").unwrap();
    let replica_port = TcpListener::bind("127.0.0.1:0").unwrap();
    let primary_addr = primary_port.local_addr().unwrap();
    let replica_addr = replica_port.local_addr().unwrap();
    let primary_file = dir.0.join("primary.aof");
    let replica_file = dir.0.join("replica.aof");
    // A node that used to be a primary may still have its old AOF in place.
    let retired_aof = resp(&["SET", "retired", "old"]);
    std::fs::write(&replica_file, &retired_aof).unwrap();

    drop(primary_port);
    let primary = Node::start(primary_addr, &primary_file, None);
    wait_for(primary_addr, &["PING"], b"+PONG\r\n");
    command(
        primary_addr,
        &["MSET", "counter", "3", "other", "before", "base", "seed"],
        b"+OK\r\n",
    );
    drop(replica_port);
    let replica = Node::start(replica_addr, &replica_file, Some(primary_addr));

    let lua = "redis.call('SET', KEYS[1], '7'); redis.call('SET', KEYS[2], 'lua'); return 'ok'";
    command(
        primary_addr,
        &["EVAL", lua, "2", "counter", "other"],
        b"$2\r\nok\r\n",
    );
    wait_for(
        replica_addr,
        &["MGET", "counter", "other"],
        b"*2\r\n$1\r\n7\r\n$3\r\nlua\r\n",
    );

    drop(primary);
    drop(replica);
    // Simulate a process crash that left a partial transaction in the local file.
    let journal = replica_journal(&replica_file);
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(journal)
        .unwrap();
    file.write_all(&resp(&["MULTI"])).unwrap();
    file.write_all(&resp(&["SET", "torn", "incomplete"]))
        .unwrap();
    drop(file);
    let primary_history = std::fs::read(&primary_file).unwrap();
    let promoted = Node::spawn(replica_addr, &replica_file, None, &["--promote"]);
    wait_for(
        replica_addr,
        &["MGET", "counter", "other", "base", "retired", "torn"],
        b"*5\r\n$1\r\n7\r\n$3\r\nlua\r\n$4\r\nseed\r\n$-1\r\n$-1\r\n",
    );
    command(replica_addr, &["INCRBY", "counter", "2"], b":9\r\n");
    command(replica_addr, &["SET", "after", "new"], b"+OK\r\n");
    assert!(!replica_journal(&replica_file).exists());
    let backup = std::fs::read_dir(&dir.0)
        .unwrap()
        .map(|entry| entry.unwrap())
        .find(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("replica.aof.before-promotion-")
        })
        .unwrap();
    assert_eq!(std::fs::read(backup.path()).unwrap(), retired_aof);

    let rejoined = Node::start(primary_addr, &primary_file, Some(replica_addr));
    wait_for(
        primary_addr,
        &["MGET", "counter", "other", "after"],
        b"*3\r\n$1\r\n9\r\n$3\r\nlua\r\n$3\r\nnew\r\n",
    );
    command(
        primary_addr,
        &["SET", "after", "wrong"],
        b"-READONLY replica accepts only reads\r\n",
    );
    assert_eq!(std::fs::read(&primary_file).unwrap(), primary_history);

    drop(promoted);
    let _restarted = Node::start(replica_addr, &replica_file, None);
    wait_for(
        replica_addr,
        &["MGET", "counter", "other", "after"],
        b"*3\r\n$1\r\n9\r\n$3\r\nlua\r\n$3\r\nnew\r\n",
    );
    command(replica_addr, &["INCR", "counter"], b":10\r\n");
    wait_for(primary_addr, &["GET", "counter"], b"$2\r\n10\r\n");
    drop(rejoined);
}

#[test]
fn promotion_refuses_an_incomplete_initial_sync() {
    let dir = TestDir::new();
    let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    proxy.set_nonblocking(true).unwrap();
    let replica_port = TcpListener::bind("127.0.0.1:0").unwrap();
    let replica_addr = replica_port.local_addr().unwrap();
    let replica_file = dir.0.join("replica.aof");
    let old_aof = resp(&["SET", "old", "data"]);
    std::fs::write(&replica_file, &old_aof).unwrap();

    drop(replica_port);
    let replica = Node::start(
        replica_addr,
        &replica_file,
        Some(proxy.local_addr().unwrap()),
    );
    let mut stream = accept_replica(&proxy, &resp(&["PSYNC", "?", "0"]));
    let partial = resp(&["SET", "partial", "value"]);
    stream
        .write_all(format!("+FULLRESYNC history {}\r\n", partial.len() + 100).as_bytes())
        .unwrap();
    stream.write_all(&partial).unwrap();
    let staging_file = replica_file.with_extension("aof.syncing.aof");
    let deadline = Instant::now() + TIMEOUT;
    while std::fs::read(&staging_file).ok().as_deref() != Some(&partial[..]) {
        assert!(
            Instant::now() < deadline,
            "replica did not record the partial sync"
        );
        sleep(Duration::from_millis(20));
    }
    drop(replica);
    assert!(!replica_journal(&replica_file).exists());
    let mut rejected = Node::spawn(replica_addr, &replica_file, None, &["--promote"]);
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Some(status) = rejected.0.try_wait().unwrap() {
            assert!(!status.success());
            break;
        }
        assert!(
            Instant::now() < deadline,
            "promotion did not reject the partial sync"
        );
        sleep(Duration::from_millis(20));
    }
    assert_eq!(std::fs::read(&replica_file).unwrap(), old_aof);
}
