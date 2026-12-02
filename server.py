import asyncio
import http
import socket
import ssl
import struct
import threading
import time
import urllib.parse
import websockets
from websockets.datastructures import Headers
from websockets.http11 import Response

UDP_IP = "0.0.0.0"
UDP_PORT = 58710
HTTPS_PORT = 8443
DEFAULT_GAIN = 0.45

clients = set()
loop = None


def get_local_ip():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
    except Exception:
        ip = "127.0.0.1"
    finally:
        s.close()
    return ip


def reastream_floats_to_interleaved_pcm16(payload: bytes, channels: int, gain: float = DEFAULT_GAIN) -> bytes:
    total_floats = len(payload) // 4
    frame_count = total_floats // channels
    if frame_count <= 0:
        return b""

    floats = struct.unpack(f"<{frame_count * channels}f", payload[: frame_count * channels * 4])

    # ReaStream envia amostras float32 por canal: [ch0_0..ch0_N-1, ch1_0..ch1_N-1, ...]
    ch_arrays = [
        floats[c * frame_count : (c + 1) * frame_count]
        for c in range(channels)
    ]

    pcm16 = bytearray(frame_count * channels * 2)
    out_idx = 0
    for f in range(frame_count):
        for c in range(channels):
            val = max(-1.0, min(1.0, ch_arrays[c][f] * gain))
            struct.pack_into("<h", pcm16, out_idx, int(val * 32767.0))
            out_idx += 2
    return bytes(pcm16)


def udp_listener():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 262144)
    sock.bind((UDP_IP, UDP_PORT))
    print(f"[UDP] Escutando ReaStream na porta {UDP_PORT}...")

    pkt_total = 0
    last_log = 0.0

    while True:
        data, addr = sock.recvfrom(65535)
        now = time.time()

        if len(data) < 47 or data[:4] != b"MRSR":
            continue

        channels = data[40]
        sample_rate = struct.unpack("<I", data[41:45])[0]
        # data[45:47] é block_samples (não block_align)
        payload = data[47:]

        if channels < 1 or channels > 8 or sample_rate < 8000:
            continue

        pcm_bytes = reastream_floats_to_interleaved_pcm16(
            payload=payload,
            channels=channels,
            gain=DEFAULT_GAIN,
        )
        if not pcm_bytes:
            continue

        header = struct.pack("<HB", sample_rate // 100, channels)
        packet = header + pcm_bytes
        pkt_total += 1

        if now - last_log >= 2.0:
            print(
                f"[UDP OK] Pacotes={pkt_total} | De={addr[0]} | "
                f"{sample_rate}Hz {channels}ch | Clientes={len(clients)}"
            )
            last_log = now

        if loop and clients:
            asyncio.run_coroutine_threadsafe(broadcast(packet), loop)


async def broadcast(message):
    if not clients:
        return
    dead = set()
    for ws in list(clients):
        try:
            await ws.send(message)
        except Exception:
            dead.add(ws)
    clients.difference_update(dead)


async def ws_handler(websocket):
    clients.add(websocket)
    print(f"[WEB] Celular conectado via WSS (/ws)! Total: {len(clients)}")
    try:
        await websocket.wait_closed()
    finally:
        clients.discard(websocket)
        print(f"[WEB] Celular desconectado. Total: {len(clients)}")


def read_static_file(path):
    clean_path = urllib.parse.urlparse(path).path
    if clean_path in ("/", ""):
        clean_path = "/index.html"
    rel = clean_path.lstrip("/")
    if ".." in rel or rel == "":
        return None, None
    try:
        with open(rel, "rb") as f:
            content = f.read()
    except OSError:
        return None, None

    if rel.endswith(".html"):
        ctype = "text/html; charset=utf-8"
    elif rel.endswith(".js"):
        ctype = "application/javascript; charset=utf-8"
    elif rel.endswith(".css"):
        ctype = "text/css; charset=utf-8"
    else:
        ctype = "application/octet-stream"
    return content, ctype


async def process_request(connection, request):
    path = urllib.parse.urlparse(request.path).path
    if path == "/ws":
        return None

    body, ctype = read_static_file(request.path)
    if body is None:
        return connection.respond(http.HTTPStatus.NOT_FOUND, "Not Found\n")

    headers = Headers([
        ("Content-Type", ctype),
        ("Content-Length", str(len(body))),
        ("Cache-Control", "no-store"),
    ])
    return Response(
        http.HTTPStatus.OK.value,
        http.HTTPStatus.OK.phrase,
        headers,
        body,
    )


async def main():
    global loop
    loop = asyncio.get_running_loop()

    threading.Thread(target=udp_listener, daemon=True).start()

    ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ssl_ctx.load_cert_chain("cert.pem", "key.pem")

    ip = get_local_ip()
    print("=" * 55)
    print("SERVIDOR UNIFICADO NA PORTA 8443 PRONTO!")
    print(f"1. No REAPER (ReaStream): aponte para 127.0.0.1 (porta {UDP_PORT})")
    print(f"2. No telemovel, abra apenas: https://{ip}:{HTTPS_PORT}")
    print("=" * 55)

    async with websockets.serve(
        ws_handler,
        "0.0.0.0",
        HTTPS_PORT,
        ssl=ssl_ctx,
        process_request=process_request,
    ):
        await asyncio.Future()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[SERVIDOR] Encerrado.")