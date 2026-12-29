#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Server-side TLS, mTLS, SNI and SCRAM-SHA-256-PLUS tests against tsdbd on both io_uring and epoll.
#
#   B=build tests/test_tls.sh [scratch dir]   (TSDB_REQUIRE_TLS=1: no openssl binary is a failure, not a skip)
set -eu
cd "$(dirname "$0")/.."
B=${B:-build}
dir=$(mktemp -d "${1:-${TMPDIR:-/tmp}}/tsdb-tls.XXXXXX")
me=$BASHPID
pids=()

stop_pid() {
    local p=$1 i
    [[ "$p" =~ ^[0-9]+$ ]] && [ "$p" -gt 1 ] || return 0
    kill "$p" 2>/dev/null || true
    for ((i = 0; i < 100; i++)); do
        ps -o stat= -p "$p" 2>/dev/null | grep -qv '^Z' || break
        sleep 0.05
    done
    ps -o stat= -p "$p" 2>/dev/null | grep -qv '^Z' && kill -9 "$p" 2>/dev/null || true
    wait "$p" 2>/dev/null || true
}

cleanup() {
    for p in "${pids[@]:-}"; do
        stop_pid "$p"
    done
    command rm -rf "${dir:?}"
}
trap cleanup EXIT

# TSDB_REQUIRE_TLS=1 (set by make test, so by CI and the weekly gate) turns a missing openssl into a failure: a runner
# image without it would otherwise drop every TLS test and stay green.
if ! command -v openssl >/dev/null 2>&1; then
    case "${TSDB_REQUIRE_TLS:-}" in
    "" | 0) echo "test_tls: SKIPPED (no openssl binary)"; exit 0 ;;
    *) echo "test_tls: FAIL: no openssl binary and TSDB_REQUIRE_TLS=${TSDB_REQUIRE_TLS} (a skip would drop all TLS coverage)" >&2; exit 1 ;;
    esac
fi

# Generate test PKI: root CA, default server cert, SNI exact cert, SNI wildcard cert, valid client cert, rogue CA + client cert.
mkdir -p "$dir/pki"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
    -keyout "$dir/pki/ca.key" -out "$dir/pki/ca.crt" -days 2 -subj "/CN=tsdb-test-ca" 2>/dev/null

make_cert() {
    local name=$1 cn=$2 san=$3 ca_crt=$4 ca_key=$5 eku=$6
    cat > "$dir/pki/$name.ext" <<EOF
basicConstraints=CA:FALSE
subjectAltName=$san
extendedKeyUsage=$eku
EOF
    openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
        -keyout "$dir/pki/$name.key" -out "$dir/pki/$name.csr" -subj "/CN=$cn" 2>/dev/null
    openssl x509 -req -in "$dir/pki/$name.csr" -CA "$ca_crt" -CAkey "$ca_key" -CAcreateserial \
        -out "$dir/pki/$name.crt" -days 2 -sha256 -extfile "$dir/pki/$name.ext" 2>/dev/null
}

make_cert server "localhost" "DNS:localhost,IP:127.0.0.1" "$dir/pki/ca.crt" "$dir/pki/ca.key" "serverAuth"
make_cert sni1 "db1.tsdb.local" "DNS:db1.tsdb.local" "$dir/pki/ca.crt" "$dir/pki/ca.key" "serverAuth"
make_cert sniwc "wc.tsdb.local" "DNS:*.wc.tsdb.local" "$dir/pki/ca.crt" "$dir/pki/ca.key" "serverAuth"
make_cert client "ingest-client" "DNS:ingest-client" "$dir/pki/ca.crt" "$dir/pki/ca.key" "clientAuth"

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
    -keyout "$dir/pki/rogue-ca.key" -out "$dir/pki/rogue-ca.crt" -days 2 -subj "/CN=rogue-ca" 2>/dev/null
make_cert rogue-client "rogue" "DNS:rogue" "$dir/pki/rogue-ca.crt" "$dir/pki/rogue-ca.key" "clientAuth"

# Encrypted private key (must fail cleanly at startup without prompting on tty).
openssl pkey -in "$dir/pki/server.key" -aes256 -passout pass:testpass -out "$dir/pki/server-enc.key" 2>/dev/null

# Config validation checks (bad combos must exit 2).
expect_exit() {
    local want=$1 desc=$2; shift 2
    local rc=0
    "$@" >/dev/null 2>&1 || rc=$?
    [ "$rc" -eq "$want" ] || { echo "FAIL: $desc (got exit $rc, expected $want)"; exit 1; }
}
expect_exit 2 "cert without key" "$B/tsdbd" --no-config --dir "$dir/bad" --tls-cert "$dir/pki/server.crt" --check-config
expect_exit 2 "require without ca" "$B/tsdbd" --no-config --dir "$dir/bad" --tls-cert "$dir/pki/server.crt" --tls-key "$dir/pki/server.key" --tls-client-auth require --check-config
expect_exit 2 "ca without client-auth" "$B/tsdbd" --no-config --dir "$dir/bad" --tls-cert "$dir/pki/server.crt" --tls-key "$dir/pki/server.key" --tls-ca "$dir/pki/ca.crt" --check-config
expect_exit 2 "bad sni" "$B/tsdbd" --no-config --dir "$dir/bad" --tls-cert "$dir/pki/server.crt" --tls-key "$dir/pki/server.key" --tls-sni "badentry" --check-config
expect_exit 2 "metrics tls cert without key" "$B/tsdbd" --no-config --dir "$dir/bad" --metrics-port auto --metrics-tls-cert "$dir/pki/server.crt" --check-config
expect_exit 2 "metrics tls without metrics-port" "$B/tsdbd" --no-config --dir "$dir/bad" --metrics-tls-cert "$dir/pki/server.crt" --metrics-tls-key "$dir/pki/server.key" --check-config
expect_exit 2 "metrics tls require without ca" "$B/tsdbd" --no-config --dir "$dir/bad" --metrics-port auto --metrics-tls-cert "$dir/pki/server.crt" --metrics-tls-key "$dir/pki/server.key" --metrics-tls-client-auth require --check-config
expect_exit 2 "metrics tls ca without client-auth" "$B/tsdbd" --no-config --dir "$dir/bad" --metrics-port auto --metrics-tls-cert "$dir/pki/server.crt" --metrics-tls-key "$dir/pki/server.key" --metrics-tls-ca "$dir/pki/ca.crt" --check-config
expect_exit 1 "encrypted private key" "$B/tsdbd" --no-config --dir "$dir/bad" --tls-cert "$dir/pki/server.crt" --tls-key "$dir/pki/server-enc.key" --no-auth </dev/null

# Prepare database with a superuser for SCRAM-SHA-256-PLUS tests.
mkdir -p "$dir/db"
TSDB_PASSWORD=s3cret-pass "$B/tsdb" "$dir/db" user add admin --superuser >/dev/null

for io_mode in uring epoll; do
    if [ "$io_mode" = uring ] && [ "${IO:-}" = epoll ]; then
        continue
    fi
    pf="$dir/port.$io_mode"
    log="$dir/log.$io_mode"
    rm -f "$pf"
    "$B/tsdbd" --no-config --dir "$dir/db" --listen 127.0.0.1 --port 0 --port-file "$pf" \
        --io "$io_mode" --no-fsync --exit-with-parent="$me" \
        --tls-cert "$dir/pki/server.crt" --tls-key "$dir/pki/server.key" \
        --tls-ca "$dir/pki/ca.crt" --tls-client-auth require \
        --tls-sni "db1.tsdb.local=$dir/pki/sni1.crt:$dir/pki/sni1.key" \
        --tls-sni "*.wc.tsdb.local=$dir/pki/sniwc.crt:$dir/pki/sniwc.key" \
        --metrics-port auto --metrics-bind 127.0.0.1 \
        --metrics-tls-cert "$dir/pki/server.crt" --metrics-tls-key "$dir/pki/server.key" \
        --metrics-tls-ca "$dir/pki/ca.crt" --metrics-tls-client-auth require \
        > "$log" 2>&1 &
    pid=$!
    pids+=("$pid")
    for _ in $(seq 1 100); do
        [ -s "$pf" ] && break
        if ! ps -o stat= -p "$pid" 2>/dev/null | grep -qv '^Z'; then
            if [ "$io_mode" = uring ] && grep -qE 'io_uring: (Function not implemented|Operation not permitted|Operation not supported|not in this build)' "$log"; then
                echo "test_tls (uring): SKIPPED (io_uring unavailable in this environment)"
                stop_pid "$pid"
                continue 2
            fi
            echo "FAIL: tsdbd ($io_mode) exited early:"
            cat "$log"
            exit 1
        fi
        sleep 0.05
    done
    [ -s "$pf" ] || { echo "FAIL: tsdbd ($io_mode) did not write port file"; cat "$log"; exit 1; }
    port=$(awk '{print $1}' "$pf")
    mport=$(awk '{print $3}' "$pf")
    [ -n "$mport" ] && [ "$mport" -gt 0 ] || { echo "FAIL: tsdbd ($io_mode) did not write metrics port"; cat "$log"; exit 1; }

    python3 - "$port" "$dir/pki" "$io_mode" "$mport" <<'PY'
import base64, hashlib, hmac, os, socket, ssl, struct, sys

port = int(sys.argv[1])
pki = sys.argv[2]
io_mode = sys.argv[3]

def recv_exact(s, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = s.recv(n - len(buf))
        if not chunk:
            raise EOFError("unexpected EOF")
        buf.extend(chunk)
    return bytes(buf)

def send_frame(s, rid, op, payload=b""):
    hdr = struct.pack("<IIB", 5 + len(payload), rid, op)
    s.sendall(hdr + payload)

def recv_frame(s):
    flen, rid, op, status = struct.unpack("<IIBi", recv_exact(s, 13))
    assert op == 0, f"unexpected reply op: {op}"
    body = recv_exact(s, flen - 9)
    return rid, status, body

def make_ctx(client_cert=True, rogue=False):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_verify_locations(os.path.join(pki, "ca.crt"))
    ctx.check_hostname = True
    if client_cert:
        if rogue:
            ctx.load_cert_chain(os.path.join(pki, "rogue-client.crt"), os.path.join(pki, "rogue-client.key"))
        else:
            ctx.load_cert_chain(os.path.join(pki, "client.crt"), os.path.join(pki, "client.key"))
    return ctx

def connect_tls(sni_host, client_cert=True, rogue=False):
    ctx = make_ctx(client_cert=client_cert, rogue=rogue)
    raw = socket.create_connection(("127.0.0.1", port), timeout=5.0)
    return ctx.wrap_socket(raw, server_hostname=sni_host)

def hello(s):
    send_frame(s, 1, 1, struct.pack("<I", 16))
    rid, st, body = recv_frame(s)
    assert rid == 1 and st == 0, f"hello failed: {st}"
    ver, flags, nmech = struct.unpack_from("<IHH", body, 0)
    off = 8
    mechs = []
    for _ in range(nmech):
        ml = body[off]
        off += 1
        mechs.append(body[off:off+ml].decode("ascii"))
        off += ml
    return ver, flags, mechs

def scram_login(s, user, password, mech="SCRAM-SHA-256-PLUS", gs2=None, bad_cb=False):
    cb_data = hashlib.sha256(s.getpeercert(binary_form=True)).digest()
    if bad_cb:
        cb_data = bytes([cb_data[0] ^ 0xff]) + cb_data[1:]
    if gs2 is None:
        gs2 = "p=tls-server-end-point,," if mech == "SCRAM-SHA-256-PLUS" else "n,,"
    cnonce = base64.b64encode(os.urandom(18)).decode("ascii")
    bare = f"n={user},r={cnonce}"
    cf = (gs2 + bare).encode("utf-8")
    mb = mech.encode("ascii")
    send_frame(s, 2, 29, struct.pack("<B", len(mb)) + mb + struct.pack("<H", len(cf)) + cf)
    rid, st, body = recv_frame(s)
    if st != 0:
        return st
    sfl = struct.unpack_from("<H", body, 0)[0]
    sf = body[2:2+sfl].decode("ascii")
    parts = dict(p.split("=", 1) for p in sf.split(","))
    snonce = parts["r"]
    salt = base64.b64decode(parts["s"])
    iters = int(parts["i"])
    salted = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iters, dklen=32)
    ck = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    sk = hmac.new(salted, b"Server Key", hashlib.sha256).digest()
    stored = hashlib.sha256(ck).digest()
    c_raw = gs2.encode("ascii") + (cb_data if mech == "SCRAM-SHA-256-PLUS" else b"")
    c_b64 = base64.b64encode(c_raw).decode("ascii")
    wo = f"c={c_b64},r={snonce}"
    am = f"{bare},{sf},{wo}".encode("utf-8")
    sig = hmac.new(stored, am, hashlib.sha256).digest()
    proof = bytes(a ^ b for a, b in zip(ck, sig))
    fin = f"{wo},p={base64.b64encode(proof).decode('ascii')}".encode("ascii")
    send_frame(s, 3, 30, struct.pack("<H", len(fin)) + fin)
    rid, st, body = recv_frame(s)
    if st != 0:
        return st
    svl = struct.unpack_from("<H", body, 0)[0]
    sv = body[2:2+svl].decode("ascii")
    exp_sv = "v=" + base64.b64encode(hmac.new(sk, am, hashlib.sha256).digest()).decode("ascii")
    assert sv == exp_sv, "server signature mismatch"
    return 0

# 1. mTLS: missing client cert must fail handshake or first read
try:
    with connect_tls("localhost", client_cert=False) as s:
        hello(s)
    raise AssertionError("mTLS accepted connection without client cert!")
except (ssl.SSLError, OSError, EOFError):
    pass

# 2. mTLS: untrusted rogue client cert must fail
try:
    with connect_tls("localhost", client_cert=True, rogue=True) as s:
        hello(s)
    raise AssertionError("mTLS accepted rogue client cert!")
except (ssl.SSLError, OSError, EOFError):
    pass

# 3. Default cert + HELLO advertises SCRAM-SHA-256-PLUS + successful PLUS login + insert/query round-trip
with connect_tls("localhost") as s:
    ver, flags, mechs = hello(s)
    assert (flags & 1) != 0, "HELLO_AUTH not set"
    assert (flags & 2) == 0, "HELLO_RDMA must not be set over TLS"
    assert mechs == ["SCRAM-SHA-256-PLUS", "SCRAM-SHA-256"], f"unexpected mechs: {mechs}"
    assert scram_login(s, "admin", "s3cret-pass", mech="SCRAM-SHA-256-PLUS") == 0
    # Create series + insert + query_raw over TLS
    name = f"tls.metric.{io_mode}".encode()
    send_frame(s, 4, 2, struct.pack("<BH", 1, len(name)) + name)
    _, st, b = recv_frame(s)
    assert st == 0 and len(b) == 8
    sid = struct.unpack("<Q", b)[0]
    # Insert 2000 rows (larger than one TLS record -> tests multi-record TLS framing!)
    n = 2000
    ts = b"".join(struct.pack("<q", 1000 + i) for i in range(n))
    vs = b"".join(struct.pack("<f", float(i)) for i in range(n))
    send_frame(s, 5, 4, struct.pack("<IIQ", n, 0, sid) + ts + vs)
    _, st, _ = recv_frame(s)
    assert st == 0
    send_frame(s, 6, 5, struct.pack("<Qqq", sid, 0, 100000))
    got = 0
    while True:
        _, st, b = recv_frame(s)
        assert st == 0
        last, cnt = struct.unpack_from("<BI", b, 0)
        got += cnt
        if last:
            break
    assert got == n, f"got {got} rows, expected {n}"

# 4. SNI exact match (db1.tsdb.local) + channel binding bound to SNI cert!
with connect_tls("db1.tsdb.local") as s:
    assert s.getpeercert()["subject"][0][0] == ("commonName", "db1.tsdb.local")
    hello(s)
    assert scram_login(s, "admin", "s3cret-pass", mech="SCRAM-SHA-256-PLUS") == 0

# 5. SNI wildcard match (alpha.wc.tsdb.local -> *.wc.tsdb.local) + channel binding bound to wildcard cert!
with connect_tls("alpha.wc.tsdb.local") as s:
    assert s.getpeercert()["subject"][0][0] == ("commonName", "wc.tsdb.local")
    hello(s)
    assert scram_login(s, "admin", "s3cret-pass", mech="SCRAM-SHA-256-PLUS") == 0

# 6. Wrong channel-binding digest MUST be rejected (-17 = TSDB_ERR_AUTH)
with connect_tls("localhost") as s:
    hello(s)
    assert scram_login(s, "admin", "s3cret-pass", mech="SCRAM-SHA-256-PLUS", bad_cb=True) == -17

# 7. RFC 5802 §6 downgrade attempt ("y,," with SCRAM-SHA-256 when PLUS offered) MUST be rejected (-17)
with connect_tls("localhost") as s:
    hello(s)
    assert scram_login(s, "admin", "s3cret-pass", mech="SCRAM-SHA-256", gs2="y,,") == -17

# 8. Plain SCRAM-SHA-256 ("n,,") still works over TLS for legacy clients
with connect_tls("localhost") as s:
    hello(s)
    assert scram_login(s, "admin", "s3cret-pass", mech="SCRAM-SHA-256", gs2="n,,") == 0

# 9. Clean TLS close_notify on an idle connection right after handshake (UAF regression: tls_pump_in n==0)
for _ in range(4):
    s = connect_tls("localhost")
    try:
        s.unwrap() # sends TLS close_notify cleanly; server closes TCP once drained
    except (ssl.SSLError, OSError):
        pass
    s.close()

# 10. AUTH_CONTINUE followed immediately by close_notify or malformed frame in the same flight
#     (UAF regression: auth_hold -> take_notes -> submit_recv -> tls_pump_in)
for mode in ("close_notify", "malformed"):
    s = connect_tls("localhost")
    hello(s)
    cb_data = hashlib.sha256(s.getpeercert(binary_form=True)).digest()
    gs2 = "p=tls-server-end-point,,"
    cnonce = base64.b64encode(os.urandom(18)).decode("ascii")
    bare = f"n=admin,r={cnonce}"
    cf = (gs2 + bare).encode("utf-8")
    mb = b"SCRAM-SHA-256-PLUS"
    send_frame(s, 2, 29, struct.pack("<B", len(mb)) + mb + struct.pack("<H", len(cf)) + cf)
    _, st, body = recv_frame(s)
    assert st == 0
    sfl = struct.unpack_from("<H", body, 0)[0]
    sf = body[2:2+sfl].decode("ascii")
    parts = dict(p.split("=", 1) for p in sf.split(","))
    salted = hashlib.pbkdf2_hmac("sha256", b"s3cret-pass", base64.b64decode(parts["s"]), int(parts["i"]), dklen=32)
    ck = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    stored = hashlib.sha256(ck).digest()
    c_b64 = base64.b64encode(gs2.encode("ascii") + cb_data).decode("ascii")
    wo = f"c={c_b64},r={parts['r']}"
    sig = hmac.new(stored, f"{bare},{sf},{wo}".encode("utf-8"), hashlib.sha256).digest()
    proof = bytes(a ^ b for a, b in zip(ck, sig))
    fin = f"{wo},p={base64.b64encode(proof).decode('ascii')}".encode("ascii")
    payload = struct.pack("<H", len(fin)) + fin
    frame = struct.pack("<IIB", 5 + len(payload), 3, 30) + payload
    if mode == "close_notify":
        s.sendall(frame)
        try:
            s.unwrap()
        except (ssl.SSLError, OSError):
            pass
    else:
        # Malformed frame (length 0x7fffffff > max) right behind AUTH_CONTINUE in one write
        bad = struct.pack("<IIB", 0x7fffffff, 4, 1)
        s.sendall(frame + bad)
        try:
            recv_frame(s)
            recv_frame(s)
        except (ssl.SSLError, OSError, EOFError):
            pass
    s.close()

# 11. Large reply (> 1.5 MiB) under TLS send backpressure (chunked 256 KiB encryption + small SO_RCVBUF)
with connect_tls("localhost") as s:
    hello(s)
    assert scram_login(s, "admin", "s3cret-pass", mech="SCRAM-SHA-256-PLUS") == 0
    name = f"tls.big.{io_mode}".encode()
    send_frame(s, 10, 2, struct.pack("<BH", 1, len(name)) + name)
    _, st, b = recv_frame(s)
    assert st == 0 and len(b) == 8
    sid = struct.unpack("<Q", b)[0]
    n_big = 150000 # 150k * 12B = 1.8 MiB raw reply >> 256 KiB TLS send chunk
    batch = 30000
    for off in range(0, n_big, batch):
        ts = struct.pack(f"<{batch}q", *(1_000_000 + off + i for i in range(batch)))
        vs = struct.pack(f"<{batch}f", *(float((off + i) % 1024) for i in range(batch)))
        send_frame(s, 11 + off, 4, struct.pack("<IIQ", batch, 0, sid) + ts + vs)
        _, st, _ = recv_frame(s)
        assert st == 0
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16384)
    send_frame(s, 99, 5, struct.pack("<Qqq", sid, 0, 10**12))
    got = 0
    while True:
        _, st, b = recv_frame(s)
        assert st == 0
        last, cnt = struct.unpack_from("<BI", b, 0)
        got += cnt
        if last:
            break
    assert got == n_big, f"TLS backpressure read got {got} rows, expected {n_big}"

# Server must still be alive and responsive after all edge cases
with connect_tls("localhost") as s:
    hello(s)
    assert scram_login(s, "admin", "s3cret-pass", mech="SCRAM-SHA-256-PLUS") == 0

print(f"test_tls ({io_mode}): PASS (TLS, mTLS, SNI exact+wildcard, SCRAM-SHA-256-PLUS, downgrade, close_notify, auth_hold, backpressure)")
mport = int(sys.argv[4])

def https_req(path, method="GET", client_cert=True, rogue=False):
    ctx = make_ctx(client_cert=client_cert, rogue=rogue)
    raw = socket.create_connection(("127.0.0.1", mport), timeout=5.0)
    with ctx.wrap_socket(raw, server_hostname="localhost") as s:
        s.sendall(f"{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".encode("ascii"))
        chunks = []
        while True:
            d = s.recv(4096)
            if not d:
                break
            chunks.append(d)
        return b"".join(chunks).decode("utf-8", errors="replace")

# M1. Plaintext HTTP to TLS metrics port must fail
with socket.create_connection(("127.0.0.1", mport), timeout=5.0) as s:
    s.sendall(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
    resp = s.recv(4096)
    assert not resp.startswith(b"HTTP/"), f"TLS metrics port answered plaintext: {resp[:64]!r}"

# M2. mTLS on metrics port: missing client cert must fail
try:
    resp = https_req("/metrics", client_cert=False)
    assert not resp.startswith("HTTP/1.1 200"), f"metrics mTLS accepted missing client cert: {resp[:64]!r}"
except (ssl.SSLError, OSError, EOFError):
    pass

# M3. mTLS on metrics port: rogue client cert must fail
try:
    resp = https_req("/metrics", client_cert=True, rogue=True)
    assert not resp.startswith("HTTP/1.1 200"), f"metrics mTLS accepted rogue client cert: {resp[:64]!r}"
except (ssl.SSLError, OSError, EOFError):
    pass

# M4. Valid mTLS GET /metrics, HEAD /metrics, 404 /nope, and scrape counter increment
r1 = https_req("/metrics")
assert r1.startswith("HTTP/1.1 200 OK\r\n"), f"bad metrics TLS reply: {r1[:120]!r}"
assert "tsdb_metrics_scrapes_total " in r1 and "tsdb_start_time_seconds " in r1
rh = https_req("/metrics", method="HEAD")
assert rh.startswith("HTTP/1.1 200 OK\r\n") and rh.endswith("\r\n\r\n")
r404 = https_req("/nope")
assert r404.startswith("HTTP/1.1 404 Not Found\r\n")
r2 = https_req("/metrics")
assert "tsdb_metrics_scrapes_total 2\n" in r2, f"expected 2 scrapes in:\n{r2[-400:]}"
print(f"test_tls ({io_mode}, metrics HTTPS/mTLS): PASS")
PY
    stop_pid "$pid"
done

# Plaintext server: RFC 5802 §6 allows "y,," when server did NOT offer SCRAM-SHA-256-PLUS (TLS-terminating proxy case)
pf="$dir/port.plain"
log="$dir/log.plain"
"$B/tsdbd" --no-config --dir "$dir/db" --listen 127.0.0.1 --port 0 --port-file "$pf" \
    --io epoll --no-fsync --exit-with-parent="$me" > "$log" 2>&1 &
pid=$!
pids+=("$pid")
for _ in $(seq 1 100); do [ -s "$pf" ] && break; sleep 0.05; done
[ -s "$pf" ] || { echo "FAIL: plaintext tsdbd did not start"; cat "$log"; exit 1; }
port=$(awk '{print $1}' "$pf")
python3 - "$port" <<'PY'
import base64, hashlib, hmac, os, socket, struct, sys
port = int(sys.argv[1])
def recv_exact(s, n):
    buf = bytearray()
    while len(buf) < n:
        c = s.recv(n - len(buf))
        if not c: raise EOFError()
        buf.extend(c)
    return bytes(buf)
def send_frame(s, rid, op, payload=b""):
    s.sendall(struct.pack("<IIB", 5 + len(payload), rid, op) + payload)
def recv_frame(s):
    flen, rid, op, st = struct.unpack("<IIBi", recv_exact(s, 13))
    return rid, st, recv_exact(s, flen - 9)
with socket.create_connection(("127.0.0.1", port), timeout=5.0) as s:
    send_frame(s, 1, 1, struct.pack("<I", 16))
    _, st, _ = recv_frame(s)
    assert st == 0
    cnonce = base64.b64encode(os.urandom(18)).decode("ascii")
    bare = f"n=admin,r={cnonce}"
    cf = ("y,," + bare).encode("utf-8")
    mb = b"SCRAM-SHA-256"
    send_frame(s, 2, 29, struct.pack("<B", len(mb)) + mb + struct.pack("<H", len(cf)) + cf)
    _, st, body = recv_frame(s)
    assert st == 0, f"plaintext server refused y,,: {st}"
    sfl = struct.unpack_from("<H", body, 0)[0]
    sf = body[2:2+sfl].decode("ascii")
    parts = dict(p.split("=", 1) for p in sf.split(","))
    salted = hashlib.pbkdf2_hmac("sha256", b"s3cret-pass", base64.b64decode(parts["s"]), int(parts["i"]), dklen=32)
    ck = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    stored = hashlib.sha256(ck).digest()
    wo = f"c=eSws,r={parts['r']}"
    sig = hmac.new(stored, f"{bare},{sf},{wo}".encode("utf-8"), hashlib.sha256).digest()
    proof = bytes(a ^ b for a, b in zip(ck, sig))
    fin = f"{wo},p={base64.b64encode(proof).decode('ascii')}".encode("ascii")
    send_frame(s, 3, 30, struct.pack("<H", len(fin)) + fin)
    _, st, _ = recv_frame(s)
    assert st == 0, f"plaintext y,, finish failed: {st}"
print("test_tls (plain y,,): PASS")
PY
stop_pid "$pid"

echo "test_tls: ALL PASSED"
