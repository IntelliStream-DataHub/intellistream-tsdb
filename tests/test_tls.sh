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
make_cert peer "localhost" "DNS:localhost,IP:127.0.0.1" "$dir/pki/ca.crt" "$dir/pki/ca.key" "serverAuth,clientAuth"
make_cert sni1 "db1.tsdb.local" "DNS:db1.tsdb.local" "$dir/pki/ca.crt" "$dir/pki/ca.key" "serverAuth"
make_cert sniwc "wc.tsdb.local" "DNS:*.wc.tsdb.local" "$dir/pki/ca.crt" "$dir/pki/ca.key" "serverAuth"
make_cert client "ingest-client" "DNS:ingest-client" "$dir/pki/ca.crt" "$dir/pki/ca.key" "clientAuth"

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
    -keyout "$dir/pki/rogue-ca.key" -out "$dir/pki/rogue-ca.crt" -days 2 -subj "/CN=rogue-ca" 2>/dev/null
make_cert rogue-client "rogue" "DNS:rogue" "$dir/pki/rogue-ca.crt" "$dir/pki/rogue-ca.key" "clientAuth"
make_cert rogue-peer "localhost" "DNS:localhost,IP:127.0.0.1" "$dir/pki/rogue-ca.crt" "$dir/pki/rogue-ca.key" "serverAuth,clientAuth"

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
expect_exit 2 "cli tls-ca without tls" "$B/tsdb" --no-config user whoami --server 127.0.0.1:1 --login admin --tls-ca "$dir/pki/ca.crt"
expect_exit 2 "cli tls-cert without key" "$B/tsdb" --no-config user whoami --server 127.0.0.1:1 --login admin --tls --tls-cert "$dir/pki/client.crt"
expect_exit 2 "cli bad tls-min-version" "$B/tsdb" --no-config user whoami --server 127.0.0.1:1 --login admin --tls --tls-min-version 1.1
expect_exit 2 "cli bad --tls=1" "$B/tsdb" --no-config create --server 127.0.0.1:1 --login admin --tls=1 foo
expect_exit 2 "cli unknown --tls-foo" "$B/tsdb" --no-config query --server 127.0.0.1:1 --login admin --tls-foo bar 0 1
expect_exit 2 "cli import tls without server" "$B/tsdb" --no-config "$dir/db" import --tls /dev/null
expect_exit 2 "peer tls without cluster" "$B/tsdbd" --no-config --dir "$dir/bad" --peer-tls-cert "$dir/pki/peer.crt" --peer-tls-key "$dir/pki/peer.key" --peer-tls-ca "$dir/pki/ca.crt" --check-config
expect_exit 2 "peer tls missing ca" "$B/tsdbd" --no-config --cluster --role both --dir "$dir/bad" --state-dir "$dir/badst" --cluster-secret-file "$dir/badsec" --peer-tls-cert "$dir/pki/peer.crt" --peer-tls-key "$dir/pki/peer.key" --check-config
expect_exit 2 "peer tls with peer-rdma on" "$B/tsdbd" --no-config --cluster --role both --dir "$dir/bad" --state-dir "$dir/badst" --cluster-secret-file "$dir/badsec" --peer-tls-cert "$dir/pki/peer.crt" --peer-tls-key "$dir/pki/peer.key" --peer-tls-ca "$dir/pki/ca.crt" --peer-rdma on --check-config
expect_exit 2 "cli cluster peer-tls missing ca" "$B/tsdb" --no-config cluster status 127.0.0.1:1 --secret-file "$dir/badsec" --peer-tls-cert "$dir/pki/peer.crt" --peer-tls-key "$dir/pki/peer.key"
expect_exit 2 "cli cluster unknown peer-tls" "$B/tsdb" --no-config cluster status 127.0.0.1:1 --secret-file "$dir/badsec" --peer-tls-bogus foo

# Prepare database with a superuser for SCRAM-SHA-256-PLUS tests, and a small export dump for TLS import.
mkdir -p "$dir/db" "$dir/imp-src"
TSDB_PASSWORD=s3cret-pass "$B/tsdb" "$dir/db" user add admin --superuser >/dev/null
printf 's3cret-pass\n' > "$dir/admin.pw"
chmod 600 "$dir/admin.pw"
printf '1000\t12.5\n2000\t25.0\n' | "$B/tsdb" "$dir/imp-src" insert tls.imported >/dev/null
"$B/tsdb" "$dir/imp-src" export -o "$dir/imp.dump" >/dev/null 2>&1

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
    send_frame(s, 1, 1, struct.pack("<I", 19))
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

    # C client (libtsdbclient) + tsdb CLI over TLS / mTLS / SNI / SCRAM-SHA-256-PLUS
    # Negative checks: missing client cert, rogue client cert, untrusted CA, wrong SNI
    expect_exit 1 "cli mTLS missing client cert ($io_mode)" \
        env TSDB_LOGIN_PASSWORD=s3cret-pass "$B/tsdb" --no-config user whoami --server "127.0.0.1:$port" --login admin \
        --tls --tls-ca "$dir/pki/ca.crt"
    expect_exit 1 "cli mTLS rogue client cert ($io_mode)" \
        env TSDB_LOGIN_PASSWORD=s3cret-pass "$B/tsdb" --no-config user whoami --server "127.0.0.1:$port" --login admin \
        --tls --tls-ca "$dir/pki/ca.crt" --tls-cert "$dir/pki/rogue-client.crt" --tls-key "$dir/pki/rogue-client.key"
    expect_exit 1 "cli mTLS untrusted CA ($io_mode)" \
        env TSDB_LOGIN_PASSWORD=s3cret-pass "$B/tsdb" --no-config user whoami --server "127.0.0.1:$port" --login admin \
        --tls --tls-ca "$dir/pki/rogue-ca.crt" --tls-cert "$dir/pki/client.crt" --tls-key "$dir/pki/client.key"
    expect_exit 1 "cli mTLS wrong SNI ($io_mode)" \
        env TSDB_LOGIN_PASSWORD=s3cret-pass "$B/tsdb" --no-config user whoami --server "127.0.0.1:$port" --login admin \
        --tls --tls-ca "$dir/pki/ca.crt" --tls-cert "$dir/pki/client.crt" --tls-key "$dir/pki/client.key" --tls-sni wrong.example

    # Valid mTLS via IP SAN (127.0.0.1) + SCRAM-SHA-256-PLUS
    who=$(TSDB_LOGIN_PASSWORD=s3cret-pass "$B/tsdb" --no-config user whoami --server "127.0.0.1:$port" --login admin \
        --tls --tls-ca "$dir/pki/ca.crt" --tls-cert "$dir/pki/client.crt" --tls-key "$dir/pki/client.key")
    echo "$who" | grep -q '^admin[[:space:]]superuser$' || { echo "FAIL: cli whoami over mTLS ($io_mode): $who"; exit 1; }

    # Valid mTLS + exact SNI (db1.tsdb.local) + create
    TSDB_LOGIN_PASSWORD=s3cret-pass "$B/tsdb" --no-config create --server "127.0.0.1:$port" --login admin \
        --tls --tls-ca "$dir/pki/ca.crt" --tls-cert "$dir/pki/client.crt" --tls-key "$dir/pki/client.key" \
        --tls-sni db1.tsdb.local "cli.tls.$io_mode" >/dev/null

    # Valid mTLS + wildcard SNI (*.wc.tsdb.local) + TLS 1.3 + multi-record query (2000 rows)
    qrows=$(TSDB_LOGIN_PASSWORD=s3cret-pass "$B/tsdb" --no-config query --server "127.0.0.1:$port" --login admin \
        --tls --tls-ca "$dir/pki/ca.crt" --tls-cert "$dir/pki/client.crt" --tls-key "$dir/pki/client.key" \
        --tls-sni beta.wc.tsdb.local --tls-min-version 1.3 "tls.metric.$io_mode" 0 100000 | wc -l)
    [ "$qrows" -eq 2000 ] || { echo "FAIL: cli query over mTLS+SNI+TLS1.3 ($io_mode): got $qrows rows, expected 2000"; exit 1; }

    # Valid mTLS with --tls-insecure (bypasses server CA/hostname mismatch while still authenticating client cert + SCRAM-PLUS)
    who_insec=$(TSDB_LOGIN_PASSWORD=s3cret-pass "$B/tsdb" --no-config user whoami --server "127.0.0.1:$port" --login admin \
        --tls --tls-insecure --tls-cert "$dir/pki/client.crt" --tls-key "$dir/pki/client.key" --tls-sni wrong.example)
    echo "$who_insec" | grep -q '^admin[[:space:]]superuser$' || { echo "FAIL: cli --tls-insecure ($io_mode): $who_insec"; exit 1; }

    # Valid mTLS via tsdb.properties config file (client.tls.*) + --check-config
    cat > "$dir/cli.properties" <<EOF
client.server = 127.0.0.1:$port
client.login = admin
client.login.password.file = $dir/admin.pw
client.tls = true
client.tls.ca = $dir/pki/ca.crt
client.tls.cert = $dir/pki/client.crt
client.tls.key = $dir/pki/client.key
client.tls.sni = db1.tsdb.local
client.tls.min.version = 1.3
EOF
    chmod 600 "$dir/cli.properties"
    "$B/tsdb" --config "$dir/cli.properties" --check-config | grep -q 'client.tls = true' || { echo "FAIL: cli --check-config"; exit 1; }
    who_cfg=$("$B/tsdb" --config "$dir/cli.properties" user whoami)
    echo "$who_cfg" | grep -q '^admin[[:space:]]superuser$' || { echo "FAIL: cli config-file mTLS ($io_mode): $who_cfg"; exit 1; }

    # Valid mTLS via tsdb import --server + verify imported rows via tsdb latest --server
    TSDB_LOGIN_PASSWORD=s3cret-pass "$B/tsdb" --no-config import --server "127.0.0.1:$port" --login admin --merge \
        --tls --tls-ca "$dir/pki/ca.crt" --tls-cert "$dir/pki/client.crt" --tls-key "$dir/pki/client.key" \
        "$dir/imp.dump" >/dev/null
    lat=$(TSDB_LOGIN_PASSWORD=s3cret-pass "$B/tsdb" --no-config latest --server "127.0.0.1:$port" --login admin \
        --tls --tls-ca "$dir/pki/ca.crt" --tls-cert "$dir/pki/client.crt" --tls-key "$dir/pki/client.key" \
        tls.imported)
    echo "$lat" | grep -qE '^tls\.imported[[:space:]]+1970-01-01 00:00:02\.000[[:space:]]+25$' || \
        { echo "FAIL: cli import+latest over mTLS ($io_mode): unexpected latest output: $lat"; exit 1; }
    echo "test_tls ($io_mode, libtsdbclient + tsdb CLI mTLS/SNI/SCRAM-PLUS): PASS"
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
    send_frame(s, 1, 1, struct.pack("<I", 19))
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

# Verify --tls=false on the command line cleanly overrides client.tls = true + client.tls.* in tsdb.properties
cat > "$dir/cli-override.properties" <<EOF
client.server = 127.0.0.1:$port
client.login = admin
client.login.password.file = $dir/admin.pw
client.tls = true
client.tls.ca = $dir/pki/ca.crt
client.tls.cert = $dir/pki/client.crt
client.tls.key = $dir/pki/client.key
EOF
chmod 600 "$dir/cli-override.properties"
who_plain=$("$B/tsdb" --config "$dir/cli-override.properties" user whoami --tls=false)
echo "$who_plain" | grep -q '^admin[[:space:]]superuser$' || { echo "FAIL: cli --tls=false override: $who_plain"; exit 1; }
echo "test_tls (cli --tls=false config override): PASS"
stop_pid "$pid"

# Verify libtsdbclient ACTUALLY negotiates SCRAM-SHA-256-PLUS with exact tls-server-end-point channel binding
# when offered, and sends RFC 5802 §6 "y,," downgrade-detection when PLUS is NOT offered over TLS.
python3 - "$B/tsdb" "$dir/pki" <<'PY'
import base64, hashlib, hmac, os, socket, ssl, struct, subprocess, sys, threading

tsdb_bin, pki = sys.argv[1], sys.argv[2]

def recv_exact(s, n):
    buf = bytearray()
    while len(buf) < n:
        c = s.recv(n - len(buf))
        if not c:
            raise EOFError("short read")
        buf.extend(c)
    return bytes(buf)

def recv_req(s):
    flen, rid, op = struct.unpack("<IIB", recv_exact(s, 9))
    return rid, op, recv_exact(s, flen - 5)

def send_rep(s, rid, st, body=b""):
    s.sendall(struct.pack("<IIBi", 9 + len(body), rid, 0, st) + body)

# Compute expected SHA-256 DER digest of server.crt (signed with ecdsa-with-SHA256).
pem = open(f"{pki}/server.crt", "r").read()
der = ssl.PEM_cert_to_DER_cert(pem)
exp_cb = hashlib.sha256(der).digest()

def run_case(offer_plus):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(f"{pki}/server.crt", f"{pki}/server.key")
    ls = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    ls.settimeout(10.0)
    ls.bind(("127.0.0.1", 0))
    ls.listen(4)
    port = ls.getsockname()[1]
    seen = {}
    err = []

    def serve():
        try:
            raw, _ = ls.accept()
            with ctx.wrap_socket(raw, server_side=True) as s:
                # 1. HELLO
                rid, op, _ = recv_req(s)
                assert op == 1, f"expected HELLO (1), got {op}"
                mechs = [b"SCRAM-SHA-256-PLUS", b"SCRAM-SHA-256"] if offer_plus else [b"SCRAM-SHA-256"]
                mbytes = b"".join(struct.pack("<B", len(m)) + m for m in mechs)
                send_rep(s, rid, 0, struct.pack("<IHH", 19, 1, len(mechs)) + mbytes)
                # 2. AUTH_START
                rid, op, body = recv_req(s)
                assert op == 29, f"expected AUTH_START (29), got {op}"
                ml = body[0]
                mech = body[1:1+ml].decode("ascii")
                cl = struct.unpack_from("<H", body, 1 + ml)[0]
                cfirst = body[3+ml:3+ml+cl].decode("utf-8")
                seen["mech"] = mech
                seen["cfirst"] = cfirst
                # Compute valid SCRAM server-first + verify client-final c=
                salt = b"0123456789abcdef"
                iters = 4096
                gs2 = "p=tls-server-end-point,," if offer_plus else "y,,"
                assert cfirst.startswith(gs2), f"unexpected gs2 in {cfirst!r}"
                bare = cfirst[len(gs2):]
                cnonce = bare.split(",r=", 1)[1]
                snonce = cnonce + "srvnonce"
                sf = f"r={snonce},s={base64.b64encode(salt).decode('ascii')},i={iters}".encode("ascii")
                send_rep(s, rid, 0, struct.pack("<H", len(sf)) + sf)
                # 3. AUTH_CONTINUE
                rid, op, body = recv_req(s)
                assert op == 30, f"expected AUTH_CONTINUE (30), got {op}"
                fl = struct.unpack_from("<H", body, 0)[0]
                cfin = body[2:2+fl].decode("ascii")
                seen["cfin"] = cfin
                exp_c_raw = gs2.encode("ascii") + (exp_cb if offer_plus else b"")
                exp_c = "c=" + base64.b64encode(exp_c_raw).decode("ascii") + f",r={snonce},"
                assert cfin.startswith(exp_c), f"c= mismatch: got {cfin!r}, expected prefix {exp_c!r}"
                # Reply with valid ServerSignature so the client completes login cleanly
                wo = cfin.rsplit(",p=", 1)[0]
                am = f"{bare},{sf.decode('ascii')},{wo}".encode("utf-8")
                salted = hashlib.pbkdf2_hmac("sha256", b"s3cret-pass", salt, iters, dklen=32)
                sk = hmac.new(salted, b"Server Key", hashlib.sha256).digest()
                sv = ("v=" + base64.b64encode(hmac.new(sk, am, hashlib.sha256).digest()).decode("ascii")).encode("ascii")
                send_rep(s, rid, 0, struct.pack("<H", len(sv)) + sv)
                # 4. WHOAMI (op 31) -> reply with superuser admin
                rid, op, _ = recv_req(s)
                assert op == 31, f"expected WHOAMI (31), got {op}"
                name = b"admin"
                send_rep(s, rid, 0, struct.pack("<H", len(name)) + name + struct.pack("<BI", 1, 0))
        except Exception as e:
            err.append(e)
        finally:
            ls.close()

    t = threading.Thread(target=serve, daemon=True)
    t.start()
    env = dict(os.environ, TSDB_LOGIN_PASSWORD="s3cret-pass")
    p = subprocess.run(
        [tsdb_bin, "--no-config", "user", "whoami", "--server", f"127.0.0.1:{port}",
         "--login", "admin", "--tls", "--tls-ca", f"{pki}/ca.crt"],
        env=env, capture_output=True, text=True, timeout=10,
    )
    t.join(timeout=10)
    assert not err, f"fake server error (offer_plus={offer_plus}): {err[0]}"
    assert p.returncode == 0, f"cli failed (offer_plus={offer_plus}): {p.stderr}"
    want_mech = "SCRAM-SHA-256-PLUS" if offer_plus else "SCRAM-SHA-256"
    assert seen["mech"] == want_mech, f"expected mech {want_mech}, got {seen['mech']}"

run_case(True)
run_case(False)

# Test MOVED reconnect over TLS: server 1 returns TSDB_ERR_MOVED (-12) pointing to server 2,
# which authenticates via SCRAM-SHA-256-PLUS over a new TLS connection and answers WHOAMI.
def run_moved_tls():
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(f"{pki}/server.crt", f"{pki}/server.key")
    ls1 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    ls2 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    for ls in (ls1, ls2):
        ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        ls.settimeout(10.0)
        ls.bind(("127.0.0.1", 0))
        ls.listen(4)
    p1, p2 = ls1.getsockname()[1], ls2.getsockname()[1]
    err = []
    hits = [0, 0]

    def do_scram(s):
        rid, op, _ = recv_req(s)
        assert op == 1
        mechs = [b"SCRAM-SHA-256-PLUS", b"SCRAM-SHA-256"]
        mbytes = b"".join(struct.pack("<B", len(m)) + m for m in mechs)
        send_rep(s, rid, 0, struct.pack("<IHH", 19, 1, len(mechs)) + mbytes)
        rid, op, body = recv_req(s)
        assert op == 29
        ml = body[0]
        assert body[1:1+ml] == b"SCRAM-SHA-256-PLUS"
        cl = struct.unpack_from("<H", body, 1 + ml)[0]
        cfirst = body[3+ml:3+ml+cl].decode("utf-8")
        gs2 = "p=tls-server-end-point,,"
        bare = cfirst[len(gs2):]
        cnonce = bare.split(",r=", 1)[1]
        snonce = cnonce + "s2"
        salt = b"fedcba9876543210"
        sf = f"r={snonce},s={base64.b64encode(salt).decode('ascii')},i=4096".encode("ascii")
        send_rep(s, rid, 0, struct.pack("<H", len(sf)) + sf)
        rid, op, body = recv_req(s)
        assert op == 30
        fl = struct.unpack_from("<H", body, 0)[0]
        cfin = body[2:2+fl].decode("ascii")
        wo = cfin.rsplit(",p=", 1)[0]
        am = f"{bare},{sf.decode('ascii')},{wo}".encode("utf-8")
        salted = hashlib.pbkdf2_hmac("sha256", b"s3cret-pass", salt, 4096, dklen=32)
        sk = hmac.new(salted, b"Server Key", hashlib.sha256).digest()
        sv = ("v=" + base64.b64encode(hmac.new(sk, am, hashlib.sha256).digest()).decode("ascii")).encode("ascii")
        send_rep(s, rid, 0, struct.pack("<H", len(sv)) + sv)

    def serve1():
        try:
            raw, _ = ls1.accept()
            with ctx.wrap_socket(raw, server_side=True) as s:
                do_scram(s)
                rid, op, _ = recv_req(s)
                assert op == 31
                hits[0] += 1
                # Wire MOVED (-10) body: u16 cnt=1, {u16 vol=0, u32 epoch=1, u8 flags=0, u32 node_id=2, u16 alen, addr}
                addr = f"127.0.0.1:{p2}".encode("ascii")
                mbody = struct.pack("<HHIBIH", 1, 0, 1, 0, 2, len(addr)) + addr
                send_rep(s, rid, -10, mbody)
        except Exception as e:
            err.append(("s1", e))
        finally:
            ls1.close()

    def serve2():
        try:
            raw, _ = ls2.accept()
            with ctx.wrap_socket(raw, server_side=True) as s:
                do_scram(s)
                rid, op, _ = recv_req(s)
                assert op == 31
                hits[1] += 1
                name = b"admin"
                send_rep(s, rid, 0, struct.pack("<H", len(name)) + name + struct.pack("<BI", 1, 0))
        except Exception as e:
            err.append(("s2", e))
        finally:
            ls2.close()

    t1 = threading.Thread(target=serve1, daemon=True)
    t2 = threading.Thread(target=serve2, daemon=True)
    t1.start(); t2.start()
    env = dict(os.environ, TSDB_LOGIN_PASSWORD="s3cret-pass")
    p = subprocess.run(
        [tsdb_bin, "--no-config", "user", "whoami", "--server", f"127.0.0.1:{p1}",
         "--login", "admin", "--tls", "--tls-ca", f"{pki}/ca.crt"],
        env=env, capture_output=True, text=True, timeout=10,
    )
    t1.join(timeout=10); t2.join(timeout=10)
    assert not err, f"moved tls error: {err}"
    assert p.returncode == 0 and hits == [1, 1], f"moved tls failed: rc={p.returncode} hits={hits} err={p.stderr}"

run_moved_tls()
print("test_tls (C client SCRAM-SHA-256-PLUS + y,, downgrade + MOVED TLS reconnect): PASS")
PY

# End-to-end 3-node cluster with strict peer-port mTLS (Raft control, admin, peerlink log+fwd) AND client mTLS!
mkdir -p "$dir/cl"
"$B/tsdb" --no-config cluster secret "$dir/cl/secret" >/dev/null
cl_pids=()
cl_ports=()
cl_pports=()
for i in 1 2 3; do
    mkdir -p "$dir/cl/d$i" "$dir/cl/s$i"
    "$B/tsdb" disk init --chunks "$dir/cl/d$i:nvme" >/dev/null
    pf="$dir/cl/pf$i"
    log="$dir/cl/log$i"
    io_arg="epoll"
    "$B/tsdbd" --no-config --cluster --role both --allow-shared-device \
        --disk "$dir/cl/d$i:nvme" --state-dir "$dir/cl/s$i" --cluster-secret-file "$dir/cl/secret" \
        --listen 127.0.0.1 --advertise 127.0.0.1 --port 0 --peer-port 0 --port-file "$pf" \
        --io "$io_arg" --no-fsync --exit-with-parent="$me" \
        --tls-cert "$dir/pki/server.crt" --tls-key "$dir/pki/server.key" \
        --tls-ca "$dir/pki/ca.crt" --tls-client-auth require \
        --peer-tls-cert "$dir/pki/peer.crt" --peer-tls-key "$dir/pki/peer.key" \
        --peer-tls-ca "$dir/pki/ca.crt" --peer-tls-min-version 1.3 \
        > "$log" 2>&1 &
    p=$!
    pids+=("$p")
    cl_pids+=("$p")
    for _ in $(seq 1 120); do
        [ -s "$pf" ] && break
        sleep 0.05
    done
    [ -s "$pf" ] || { echo "FAIL: cluster node $i did not start:"; cat "$log"; exit 1; }
    cl_ports+=("$(awk '{print $1}' "$pf")")
    cl_pports+=("$(awk '{print $4}' "$pf")")
done

n1_c="127.0.0.1:${cl_ports[0]}"
n2_c="127.0.0.1:${cl_ports[1]}"
n3_c="127.0.0.1:${cl_ports[2]}"
n1_p="127.0.0.1:${cl_pports[0]}"
n2_p="127.0.0.1:${cl_pports[1]}"
n3_p="127.0.0.1:${cl_pports[2]}"

# Negative checks: plaintext admin and rogue-CA peer cert MUST be refused on the mTLS peer port.
expect_exit 1 "cluster plaintext admin rejected" \
    "$B/tsdb" --no-config cluster init "$n1_p" --secret-file "$dir/cl/secret"
expect_exit 1 "cluster rogue peer cert rejected" \
    "$B/tsdb" --no-config cluster init "$n1_p" --secret-file "$dir/cl/secret" \
    --peer-tls-cert "$dir/pki/rogue-peer.crt" --peer-tls-key "$dir/pki/rogue-peer.key" --peer-tls-ca "$dir/pki/ca.crt"

# Write tsdb.properties with cluster.peer.tls.* + client.tls.* so `tsdb cluster` uses peer mTLS from config.
cat > "$dir/cl/tsdb.properties" <<EOF
cluster.secret.file = $dir/cl/secret
cluster.peer.tls.cert = $dir/pki/peer.crt
cluster.peer.tls.key = $dir/pki/peer.key
cluster.peer.tls.ca = $dir/pki/ca.crt
cluster.peer.tls.min.version = 1.3
EOF
chmod 600 "$dir/cl/tsdb.properties"

"$B/tsdb" --config "$dir/cl/tsdb.properties" cluster init "$n1_p" >/dev/null
"$B/tsdb" --config "$dir/cl/tsdb.properties" cluster node add "$n1_p" "$n2_p" >/dev/null
"$B/tsdb" --config "$dir/cl/tsdb.properties" cluster node add "$n1_p" "$n3_p" >/dev/null

# Wait until all 3 members are UP in cluster status (exercises Raft AppendEntries + heartbeats over peer mTLS).
for _ in $(seq 1 80); do
    st=$("$B/tsdb" --config "$dir/cl/tsdb.properties" cluster status "$n2_p" 2>/dev/null || true)
    up_cnt=$(echo "$st" | grep -cE '[[:space:]]up[[:space:]]' || true)
    [ "$up_cnt" -ge 3 ] && break
    sleep 0.1
done
[ "${up_cnt:-0}" -ge 3 ] || { echo "FAIL: 3-node mTLS cluster did not reach 3 UP members:"; echo "$st"; cat "$dir/cl/log1"; exit 1; }

# Retry helper for mutating cluster admin commands while Raft voter promotion/leadership settles (esp. under ASan/TSan).
cl_admin() {
    local i out rc
    for i in $(seq 1 40); do
        out=$("$@" 2>&1) && return 0
        rc=$?
        case "$out" in
            *"not the Raft leader"*|*"outcome is unknown"*|*"leader changed"*|*"fewer live members take volumes"*|*"is not up"*)
                sleep 0.2
                continue
                ;;
            *"already exists"*|*"exists"*|*"leads it already"*)
                # Previous attempt committed right before a leadership change / CLUSTER_ERR_RETRY.
                [ "$i" -gt 1 ] && return 0
                ;;
        esac
        printf '%s\n' "$out" >&2
        return "$rc"
    done
    printf '%s\n' "$out" >&2
    return 1
}

# Add superuser and 3-replica volume over peer mTLS.
TSDB_PASSWORD=s3cret-pass cl_admin "$B/tsdb" --config "$dir/cl/tsdb.properties" cluster user add "$n2_p" admin --superuser
cl_admin "$B/tsdb" --config "$dir/cl/tsdb.properties" cluster volume add "$n3_p" v1 --replicas 3

# Wait for volume v1 to have a leader and full ISR of 1,2,3 (exercises peerlink log links over peer mTLS).
isr_ok=0
for _ in $(seq 1 100); do
    vst=$("$B/tsdb" --config "$dir/cl/tsdb.properties" cluster status volumes "$n1_p" 2>/dev/null || true)
    if echo "$vst" | grep -qE 'v1[[:space:]]+replicas=3[[:space:]]+[123][[:space:]]+[0-9]+[[:space:]]+1,2,3[[:space:]]'; then
        isr_ok=1
        break
    fi
    sleep 0.1
done
[ "$isr_ok" -eq 1 ] || { echo "FAIL: volume v1 did not reach 1,2,3 ISR over peer mTLS:"; echo "$vst"; cat "$dir/cl/log1"; exit 1; }

# Regression test: admin request > 1 KiB over peer mTLS (exercises buffered TLS plaintext past 2*HS_FRAME_MAX).
long_pfx=$(python3 -c 'print("tenant_" + "a" * 1200 + ".")')
TSDB_PASSWORD=reader-pass cl_admin "$B/tsdb" --config "$dir/cl/tsdb.properties" cluster user add "$n2_p" bigreader
cl_admin "$B/tsdb" --config "$dir/cl/tsdb.properties" cluster user grant "$n3_p" bigreader "prefix:$long_pfx" read
"$B/tsdb" --config "$dir/cl/tsdb.properties" cluster user list "$n1_p" bigreader | grep -qF "prefix:${long_pfx}" || \
    { echo "FAIL: >1 KiB cluster admin grant over peer mTLS was not persisted"; exit 1; }

# Import into node 1 over client mTLS, then query from node 2 AND node 3 (exercises peerlink fwd + log replication over peer mTLS!).
TSDB_LOGIN_PASSWORD=s3cret-pass "$B/tsdb" --no-config import --server "$n1_c" --login admin --merge \
    --volume "=v1" --tls --tls-ca "$dir/pki/ca.crt" --tls-cert "$dir/pki/client.crt" --tls-key "$dir/pki/client.key" \
    "$dir/imp.dump" >/dev/null
for ep in "$n1_c" "$n2_c" "$n3_c"; do
    lat=$(TSDB_LOGIN_PASSWORD=s3cret-pass "$B/tsdb" --no-config latest --server "$ep" --login admin \
        --tls --tls-ca "$dir/pki/ca.crt" --tls-cert "$dir/pki/client.crt" --tls-key "$dir/pki/client.key" \
        tls.imported)
    echo "$lat" | grep -qE '^tls\.imported[[:space:]]+1970-01-01 00:00:02\.000[[:space:]]+25$' || \
        { echo "FAIL: 3-node mTLS cluster query on $ep returned: $lat"; exit 1; }
done

# Transfer volume leadership over peer mTLS, verify leadership actually moved, and query again.
cur_ldr=$("$B/tsdb" --config "$dir/cl/tsdb.properties" cluster status volume 1 "$n1_p" | awk '/leader/ {print $2; exit}')
tgt_ldr=2
[ "${cur_ldr:-1}" = "2" ] && tgt_ldr=3
cl_admin "$B/tsdb" --config "$dir/cl/tsdb.properties" cluster volume transfer "$n1_p" 1 "$tgt_ldr"
new_ldr=""
for _ in $(seq 1 60); do
    new_ldr=$("$B/tsdb" --config "$dir/cl/tsdb.properties" cluster status volume 1 "$n1_p" | awk '/leader/ {print $2; exit}')
    [ "$new_ldr" = "$tgt_ldr" ] && break
    sleep 0.1
done
[ "$new_ldr" = "$tgt_ldr" ] || { echo "FAIL: volume transfer did not move leader to $tgt_ldr (got ${new_ldr:-none})"; exit 1; }
lat2=$(TSDB_LOGIN_PASSWORD=s3cret-pass "$B/tsdb" --no-config latest --server "$n1_c" --login admin \
    --tls --tls-ca "$dir/pki/ca.crt" --tls-cert "$dir/pki/client.crt" --tls-key "$dir/pki/client.key" \
    tls.imported)
echo "$lat2" | grep -qE '^tls\.imported[[:space:]]+1970-01-01 00:00:02\.000[[:space:]]+25$' || \
    { echo "FAIL: post-transfer query in mTLS cluster returned: $lat2"; exit 1; }

for p in "${cl_pids[@]}"; do
    stop_pid "$p"
done
echo "test_tls (3-node cluster peer mTLS + client mTLS + Raft + peerlink log/fwd): PASS"

echo "test_tls: ALL PASSED"
