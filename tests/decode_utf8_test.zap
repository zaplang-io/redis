import redis

# Regression coverage for zaplang-io/redis#83: every RESP/URL/stream-ID site
# that turns reply `bytes` into text must use the explicit two-arg
# `str(bytes, "utf-8")` decode. After the core change that made one-arg
# `str(bytes)` render the Python `b'...'` repr, a one-arg decode would silently
# corrupt text (values arrive as `b'...'`) and leave every invalid-UTF-8
# `except` branch dead. These assertions compare against the decoded text, so
# they fail on the repr form and stay green only on a real UTF-8 decode.

def check(bool condition, str label):
    if not condition:
        raise ValueError("FAIL: " + label)

def command(bytes socket, list[bytes] args):
    auto want = redis.encode_command(args)
    auto got = b""
    while len(got) < len(want):
        auto chunk = bytes(net.recv(socket, len(want) - len(got)))
        check(len(chunk) > 0, "complete command")
        got = got + chunk
    check(got == want, "exact command")

# ---------------------------------------------------------------------------
# URL parsing: _unquote (percent-decoded host/userinfo/query) and the raw host.
# ---------------------------------------------------------------------------

def url_decoding():
    # A percent-escaped multibyte host decodes to real text, not a b'...' repr.
    auto unicode_host = redis.parse_url("redis://%C3%BCber.example.com:6380/1")
    check(unicode_host.host == "über.example.com", "multibyte host decoded as text")
    check(unicode_host.port == 6380, "multibyte host keeps port")
    check(unicode_host.database == 1, "multibyte host keeps database")

    # A plain ASCII host still round-trips through the two-arg decode.
    auto ascii_host = redis.parse_url("redis://cache.internal:6381")
    check(ascii_host.host == "cache.internal", "ascii host decoded as text")

    # Multibyte userinfo decodes as text as well (username/password are not
    # restricted to ASCII, unlike client_name). This exercises the _unquote
    # decode on percent-escaped multibyte input.
    auto creds = redis.parse_url("redis://%C3%A9ric:p%C3%A4ss@localhost")
    check(creds.username == "éric", "multibyte username decoded")
    check(creds.password == "päss", "multibyte password decoded")

    # An ASCII percent-escaped query value still round-trips through _unquote.
    auto named = redis.parse_url("redis://localhost?client_name=worker%2D1")
    check(named.client_name == "worker-1", "percent-escaped query value decoded")

    # Invalid UTF-8 in the host must raise ValueError: the `except` branch that
    # reports "invalid Redis URL UTF-8" is only reachable with the strict decode.
    auto host_raised = False
    try:
        redis.parse_url("redis://%FFhost")
    except ValueError:
        host_raised = True
    check(host_raised, "invalid UTF-8 host raises ValueError")

    # Invalid UTF-8 in a query value raises the same way.
    auto query_raised = False
    try:
        redis.parse_url("redis://localhost?client_name=%FF")
    except ValueError:
        query_raised = True
    check(query_raised, "invalid UTF-8 query value raises ValueError")

# ---------------------------------------------------------------------------
# Error text: _error_text decodes UTF-8 and falls back to a hex diagnostic.
# ---------------------------------------------------------------------------

def error_server(bytes listener):
    auto socket = net.accept(listener)
    net.close_listener(listener)
    try:
        command(socket, [b"GET", b"ascii"])
        net.send(socket, b"-WRONGTYPE Operation against a key\r\n")
        command(socket, [b"GET", b"unicode"])
        # "ERR café message" with é encoded as the UTF-8 bytes 0xC3 0xA9.
        net.send(socket, b"-ERR caf" + bytes([195, 169]) + b" message\r\n")
        command(socket, [b"GET", b"binary"])
        # A lone 0xFF byte is not valid UTF-8 and must hit the hex fallback.
        net.send(socket, b"-ERR bad " + bytes([255, 0]) + b"\r\n")
        command(socket, [b"PING"])
        net.send(socket, b"+PONG\r\n")
    finally:
        net.close_conn(socket)

def error_text():
    auto listener = net.listen("127.0.0.1", 0)
    spawn error_server(listener)
    auto conn = redis.connect(port=net.port(listener), read_size=1)

    auto ascii_message = ""
    try:
        conn.execute([b"GET", b"ascii"])
    except redis.ResponseError as e:
        ascii_message = e
    check(ascii_message == "WRONGTYPE Operation against a key", "ascii error decoded as text")

    auto unicode_message = ""
    try:
        conn.execute([b"GET", b"unicode"])
    except redis.ResponseError as e:
        unicode_message = e
    check(unicode_message == "ERR café message", "multibyte error decoded as text")

    auto binary_message = ""
    try:
        conn.execute([b"GET", b"binary"])
    except redis.ResponseError as e:
        binary_message = e
    auto want = b"ERR bad " + bytes([255, 0])
    check(
        binary_message == "Redis server error (hex): " + hex.encode(want),
        "non-UTF-8 error uses hex fallback",
    )
    check(conn.last_error() == want, "non-UTF-8 error preserved losslessly")

    # The connection survives decoded and hex-diagnostic errors alike.
    match conn.execute([b"PING"]):
        case redis.Reply.Simple(data):
            check(data == b"PONG", "connection usable after error decoding")
        case _:
            raise ValueError("expected PONG")
    conn.disconnect()

# ---------------------------------------------------------------------------
# Stream IDs: _stream_id_valid / _stream_add_id decode the candidate ID.
# ---------------------------------------------------------------------------

def stream_server(bytes listener):
    auto socket = net.accept(listener)
    net.close_listener(listener)
    try:
        command(socket, [b"XADD", b"stream", b"5-5", b"field", b"value"])
        net.send(socket, b"$3\r\n5-5\r\n")
    finally:
        net.close_conn(socket)

def stream_ids():
    auto listener = net.listen("127.0.0.1", 0)
    spawn stream_server(listener)
    auto conn = redis.connect(port=net.port(listener), read_size=1)

    # A non-UTF-8 candidate ID is rejected during argument building, before any
    # byte reaches the server: the strict decode faults and _stream_id_valid
    # reports False, so _stream_add_id raises ValueError.
    auto bad_raised = False
    list[redis.StreamField] fields = [redis.StreamField(b"field", b"value")]
    try:
        conn.xadd(b"stream", fields, bytes([255, 45, 48]))
    except ValueError:
        bad_raised = True
    check(bad_raised, "non-UTF-8 stream ID rejected")

    # A valid canonical ms-seq ID decodes cleanly and is accepted.
    auto accepted = conn.xadd(b"stream", fields, b"5-5")
    check(accepted.unwrap() == b"5-5", "valid ms-seq stream ID accepted")
    conn.disconnect()

def main():
    url_decoding()
    error_text()
    stream_ids()
    print("UTF-8 decode sites: PASS")
