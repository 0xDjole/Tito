#!/usr/bin/env python3

import argparse
import socket
import threading


PREFACE = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
HEADERS_FRAME = 0x1


class Wire:
    def __init__(self, listen_port, target_port, stats_port):
        self.listen_port = listen_port
        self.target_port = target_port
        self.stats_port = stats_port
        self.lock = threading.Lock()
        self.from_tikv = 0
        self.to_tikv = 0
        self.requests = 0

    def count(self, field, amount):
        with self.lock:
            setattr(self, field, getattr(self, field) + amount)

    def pump(self, source, target, field, frames):
        pending = b""
        preface = True
        try:
            while True:
                data = source.recv(65536)
                if not data:
                    break
                self.count(field, len(data))
                if frames:
                    pending += data
                    if preface:
                        if len(pending) < len(PREFACE):
                            target.sendall(data)
                            continue
                        pending = pending[len(PREFACE):]
                        preface = False
                    while len(pending) >= 9:
                        length = int.from_bytes(pending[0:3], "big")
                        if len(pending) < 9 + length:
                            break
                        stream = int.from_bytes(pending[5:9], "big") & 0x7FFFFFFF
                        if pending[3] == HEADERS_FRAME and stream % 2 == 1:
                            self.count("requests", 1)
                        pending = pending[9 + length:]
                target.sendall(data)
        except OSError:
            pass
        finally:
            for side in (source, target):
                try:
                    side.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def forward(self, server):
        while True:
            try:
                client, _ = server.accept()
            except OSError:
                return
            try:
                upstream = socket.create_connection(("127.0.0.1", self.target_port))
            except OSError:
                client.close()
                continue
            for side in (client, upstream):
                side.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            threading.Thread(
                target=self.pump, args=(client, upstream, "to_tikv", True), daemon=True
            ).start()
            threading.Thread(
                target=self.pump, args=(upstream, client, "from_tikv", False), daemon=True
            ).start()

    def report(self, server):
        while True:
            try:
                client, _ = server.accept()
            except OSError:
                return
            with self.lock:
                line = f"{self.from_tikv} {self.to_tikv} {self.requests}\n"
            try:
                client.sendall(line.encode())
            except OSError:
                pass
            client.close()

    def listen(self, port):
        server = socket.socket()
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(("127.0.0.1", port))
        server.listen(512)
        return server

    def start(self):
        forward = self.listen(self.listen_port)
        report = self.listen(self.stats_port)
        threading.Thread(target=self.forward, args=(forward,), daemon=True).start()
        threading.Thread(target=self.report, args=(report,), daemon=True).start()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--listen", type=int, required=True)
    parser.add_argument("--target", type=int, required=True)
    parser.add_argument("--stats", type=int, required=True)
    arguments = parser.parse_args()
    wire = Wire(arguments.listen, arguments.target, arguments.stats)
    wire.start()
    threading.Event().wait()
