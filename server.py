import asyncio
import http.server
import socket
import ssl
import struct
import threading
import time
import websockets

UDP_IP = "0.0.0.0"
UDP_PORT = 58710
HTTPS_PORT = 8443
WSS_PORT = 8765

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

def start_https_server():
    handler = http.server.SimpleHTTPRequestHandler
    httpd = http.server.ThreadingHTTPServer(("0.0.0.0", HTTPS_PORT), handler)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain("cert.pem", "key.pem")
    httpd.socket = ctx.wrap_socket(httpd.socket, server_side=True)
    httpd.serve_forever()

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
            if now - last_log > 2.0:
                print(f"[UDP AVISO] Pacote ignorado de {addr}: {len(data)} bytes | prefixo={data[:4]}")
                last_log = now
            continue

        # Cabecalho padrao ReaStream: 47 bytes
        channels = data[40]
        sample_rate = struct.unpack("<I", data[41:45])[0]
        block_align = struct.unpack("<H", data[45:47])[0]
        payload = data[47:]

        if channels < 1 or channels > 8 or sample_rate < 8000:
            if now - last_log > 2.0:
                print(f"[UDP AVISO] Cabecalho invalido: ch={channels}, sr={sample_rate}, align={block_align}")
                last_log = now
            continue

        bytes_per_sample = block_align // channels if block_align >= channels else 4
        if bytes_per_sample == 4:
            num_floats = len(payload) // 4
            floats = struct.unpack(f"<{num_floats}f", payload[:num_floats * 4])
            pcm16 = bytearray(num_floats * 2)
            for i, f in enumerate(floats):
                val = max(-1.0, min(1.0, f))
                struct.pack_into("<h", pcm16, i * 2, int(val * 32767))
            pcm_bytes = bytes(pcm16)
        else:
            pcm_bytes = payload

        header = struct.pack("<HB", sample_rate // 100, channels)
        packet = header + pcm_bytes
        pkt_total += 1

        if now - last_log >= 2.0:
            print(f"[UDP OK] Pacotes={pkt_total} | De={addr[0]} | {sample_rate}Hz {channels}ch | Clientes={len(clients)}")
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
        except Exception as e:
            print(f"[WSS ERRO] Falha ao enviar para cliente: {e}")
            dead.add(ws)
    clients.difference_update(dead)

async def ws_handler(websocket):
    clients.add(websocket)
    print(f"[WEB] Celular conectado! Total: {len(clients)}")
    try:
        await websocket.wait_closed()
    finally:
        clients.discard(websocket)
        print(f"[WEB] Celular desconectado. Total: {len(clients)}")

async def main():
    global loop
    loop = asyncio.get_running_loop()

    threading.Thread(target=start_https_server, daemon=True).start()
    threading.Thread(target=udp_listener, daemon=True).start()

    ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ssl_ctx.load_cert_chain("cert.pem", "key.pem")

    ip = get_local_ip()
    print("=" * 55)
    print("SERVIDOR DE DIAGNOSTICO PRONTO!")
    print(f"1. No REAPER (ReaStream): aponte para 127.0.0.1 (porta {UDP_PORT})")
    print(f"2. No celular, abra: https://{ip}:{HTTPS_PORT}")
    print("=" * 55)

    async with websockets.serve(ws_handler, "0.0.0.0", WSS_PORT, ssl=ssl_ctx):
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())