from __future__ import annotations
import sys, os, json, socket, struct, threading
from pathlib import Path
from typing import List
from datetime import datetime

# ---------- Konfigurasi & Protokol ----------
CHUNK = 1024 * 64           # 64 KiB: trade-off throughput vs latency
TIMEOUT = 20                # detik; cukup agresif
MAGIC = b"LX1"              # 3 byte signature protokol
HEADER_MAX = 1_048_576      # 1 MiB batas aman header JSON

# ---------- Util Protokol (client/server) ----------
def send_header(sock: socket.socket, obj: dict) -> None:
    """Kirim header: MAGIC(3) + LEN(4, big-endian) + JSON(UTF-8)."""
    data = json.dumps(obj, separators=(",", ":")).encode("utf-8")
    sock.sendall(MAGIC + struct.pack("!I", len(data)) + data)

def recv_exact(sock: socket.socket, n: int) -> bytes:
    """Baca tepat n byte (raise jika koneksi putus)."""
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("Koneksi putus saat menerima data.")
        buf += chunk
    return bytes(buf)

def recv_header(sock: socket.socket) -> dict:
    """Terima & parse header JSON."""
    magic = recv_exact(sock, len(MAGIC))
    if magic != MAGIC:
        raise ValueError("MAGIC protokol salah.")
    (length,) = struct.unpack("!I", recv_exact(sock, 4))
    if not (0 < length <= HEADER_MAX):
        raise ValueError("Panjang header tidak valid.")
    payload = recv_exact(sock, length)
    return json.loads(payload.decode("utf-8"))

def recv_stream_to_file(sock: socket.socket, path: Path, size: int) -> None:
    """Stream biner sebesar 'size' ke file 'path' (overwrite)."""
    with open(path, "wb") as f:
        remain = size
        while remain:
            chunk = sock.recv(CHUNK if remain >= CHUNK else remain)
            if not chunk:
                raise ConnectionError("Koneksi putus sebelum selesai.")
            f.write(chunk)
            remain -= len(chunk)

# ---------- Client (pengirim) ----------
def send_files(host: str, port: int, files: List[Path], ack: bool = True) -> None:
    """Kirim 1..N file ke listener target."""
    # Validasi awal — fail fast
    meta_files = []
    for p in files:
        if not p.is_file():
            raise FileNotFoundError(f"File tidak ditemukan: {p}")
        meta_files.append({"name": p.name, "size": p.stat().st_size, "path": str(p)})

    with socket.create_connection((host, port), timeout=TIMEOUT) as s:
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        # Header batch
        send_header(s, {"op": "push", "count": len(meta_files),
                        "files": [{"name": f["name"], "size": f["size"]} for f in meta_files]})
        # Stream per-file
        for f in meta_files:
            send_header(s, {"file": f["name"], "size": f["size"]})
            with open(f["path"], "rb") as fh:
                while True:
                    buf = fh.read(CHUNK)
                    if not buf: break
                    s.sendall(buf)
            if ack:
                b = recv_exact(s, 1)
                if b != b"\x06":
                    raise ValueError("ACK tidak valid dari server.")

# ---------- Server (penerima) ----------
class ReceiverServer(threading.Thread):
    """Listener TCP multithread untuk menerima file secara paralel."""
    def __init__(self, port: int, outdir: Path, log_cb):
        super().__init__(daemon=True)
        self.port = port
        self.outdir = outdir
        self.log_cb = log_cb
        self._stop_evt = threading.Event()

    def stop(self):
        self._stop_evt.set()
        # Buka koneksi dummy agar .accept() terlepas
        try:
            with socket.create_connection(("127.0.0.1", self.port), timeout=1): pass
        except Exception:
            pass

    def run(self):
        self.outdir.mkdir(parents=True, exist_ok=True)
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("0.0.0.0", self.port))
        srv.listen(16)
        self.log_cb(f"[LISTEN] 0.0.0.0:{self.port} → simpan ke '{self.outdir}'")

        try:
            while not self._stop_evt.is_set():
                try:
                    conn, addr = srv.accept()
                except OSError:
                    break
                threading.Thread(target=self._worker, args=(conn, addr), daemon=True).start()
        finally:
            try: srv.close()
            except: pass
            self.log_cb("[LISTEN] Server berhenti.")

    def _worker(self, conn: socket.socket, addr):
        conn.settimeout(TIMEOUT)
        peer = f"{addr[0]}:{addr[1]}"
        try:
            meta = recv_header(conn)
            if not (isinstance(meta, dict) and meta.get("op") == "push"):
                raise ValueError("Operasi tidak didukung.")
            count = int(meta.get("count", 0))
            self.log_cb(f"[CONN ] {peer} → {count} file")
            for _ in range(count):
                hdr = recv_header(conn)
                fname = os.path.basename(hdr.get("file", ""))
                size = int(hdr.get("size", -1))
                if not fname or size < 0:
                    raise ValueError("Header file tidak valid.")
                dst = self.outdir / fname
                recv_stream_to_file(conn, dst, size)
                conn.sendall(b"\x06")  # ACK
                self.log_cb(f"[SAVE ] {fname} ({size} B)")
        except Exception as e:
            self.log_cb(f"[ERROR] {peer}: {e}")
        finally:
            try: conn.close()
            except: pass

# ---------- GUI (PyQt6) ----------
from PyQt6.QtWidgets import (
    QApplication, QWidget, QVBoxLayout, QGridLayout, QLabel, QLineEdit,
    QPushButton, QTextEdit, QFileDialog, QSpinBox, QHBoxLayout
)
from PyQt6.QtCore import Qt, QThread, pyqtSignal

class SendWorker(QThread):
    """Worker thread untuk kirim file agar UI tidak freeze."""
    log = pyqtSignal(str)
    done = pyqtSignal()

    def __init__(self, targets: List[str], port: int, files: List[Path]):
        super().__init__()
        self.targets = targets
        self.port = port
        self.files = files

    def run(self):
        for ip in self.targets:
            ip = ip.strip()
            if not ip: continue
            try:
                self.log.emit(f"[SEND ] → {ip}:{self.port} ({len(self.files)} file)")
                send_files(ip, self.port, self.files)
                self.log.emit(f"[OK   ] Terkirim ke {ip}")
            except Exception as e:
                self.log.emit(f"[FAIL ] {ip}: {e}")
        self.done.emit()

class LanDropApp(QWidget):
    def __init__(self):
        super().__init__()
        self.setWindowTitle("LAN Drop — Send/Receive Files")
        self.resize(720, 520)

        # --- Widgets utama ---
        self.ip_edit = QLineEdit()
        self.ip_edit.setPlaceholderText("IP target (pisah koma), contoh: 192.168.1.10,192.168.1.11")

        self.port_spin = QSpinBox()
        self.port_spin.setRange(1, 65535)
        self.port_spin.setValue(5001)

        self.outdir_edit = QLineEdit(str(Path.cwd() / "received"))
        self.btn_outdir = QPushButton("Browse…")

        self.files_edit = QLineEdit()
        self.files_edit.setReadOnly(True)
        self.btn_pick = QPushButton("Pilih File…")

        self.btn_send = QPushButton("Kirim")
        self.btn_send.setEnabled(False)

        self.log = QTextEdit()
        self.log.setReadOnly(True)

        # Layout atas (form)
        grid = QGridLayout()
        grid.addWidget(QLabel("IP Target"), 0, 0)
        grid.addWidget(self.ip_edit, 0, 1, 1, 3)
        grid.addWidget(QLabel("Port"), 1, 0)
        grid.addWidget(self.port_spin, 1, 1)
        grid.addWidget(QLabel("Folder Simpan"), 1, 2)
        grid.addWidget(self.outdir_edit, 1, 3)
        grid2 = QHBoxLayout()
        grid2.addWidget(self.btn_outdir)
        grid.addLayout(grid2, 1, 4)

        grid.addWidget(QLabel("File"), 2, 0)
        grid.addWidget(self.files_edit, 2, 1, 1, 3)
        grid.addWidget(self.btn_pick, 2, 4)

        # Tombol kirim
        btn_row = QHBoxLayout()
        btn_row.addStretch(1)
        btn_row.addWidget(self.btn_send)

        # Root layout
        root = QVBoxLayout(self)
        root.addLayout(grid)
        root.addLayout(btn_row)
        root.addWidget(QLabel("Log"))
        root.addWidget(self.log)

        # --- State ---
        self.selected_files: List[Path] = []

        # --- Event handlers ---
        self.btn_pick.clicked.connect(self.pick_files)
        self.btn_outdir.clicked.connect(self.pick_outdir)
        self.btn_send.clicked.connect(self.send_now)
        self.ip_edit.textChanged.connect(self._toggle_send_enabled)

        # --- Start listener otomatis ---
        self.server: ReceiverServer | None = None
        self._start_listener()

        # Drag & drop file langsung ke window
        self.setAcceptDrops(True)

    # ---------- Listener ----------
    def _start_listener(self):
        outdir = Path(self.outdir_edit.text()).expanduser().resolve()
        port = int(self.port_spin.value())
        # Jika sebelumnya ada server, stop lalu start lagi (mis. ganti folder/port)
        if self.server:
            self.server.stop()
        self.server = ReceiverServer(port=port, outdir=outdir, log_cb=self.append_log)
        self.server.start()

    # ---------- UI Helpers ----------
    def append_log(self, text: str):
        ts = datetime.now().strftime("%H:%M:%S")
        self.log.append(f"{ts} {text}")

    def pick_files(self):
        paths, _ = QFileDialog.getOpenFileNames(self, "Pilih File untuk Dikirim", str(Path.home()))
        if paths:
            self.selected_files = [Path(p) for p in paths]
            self.files_edit.setText("; ".join([p.name for p in self.selected_files]))
        self._toggle_send_enabled()

    def pick_outdir(self):
        dir_ = QFileDialog.getExistingDirectory(self, "Pilih Folder Penyimpanan", str(Path(self.outdir_edit.text())))
        if dir_:
            self.outdir_edit.setText(dir_)
            # Restart listener agar tulis ke folder baru
            self._start_listener()
            self.append_log(f"[CONF ] Folder simpan diubah ke: {dir_}")

    def _toggle_send_enabled(self):
        self.btn_send.setEnabled(bool(self.selected_files and self.ip_edit.text().strip()))

    # ---------- Drag & Drop ----------
    def dragEnterEvent(self, e):
        if e.mimeData().hasUrls():
            e.acceptProposedAction()

    def dropEvent(self, e):
        urls = e.mimeData().urls()
        added = []
        for u in urls:
            p = Path(u.toLocalFile())
            if p.is_file():
                added.append(p)
        if added:
            self.selected_files = added
            self.files_edit.setText("; ".join([p.name for p in self.selected_files]))
            self._toggle_send_enabled()

    # ---------- Kirim ----------
    def send_now(self):
        targets = [t.strip() for t in self.ip_edit.text().split(",") if t.strip()]
        if not targets:
            self.append_log("[INFO ] IP target kosong.")
            return
        if not self.selected_files:
            self.append_log("[INFO ] Tidak ada file terpilih.")
            return

        port = int(self.port_spin.value())
        # Kirim paralel per target agar cepat
        self.btn_send.setEnabled(False)
        self.append_log(f"[INFO ] Mulai kirim ke {len(targets)} target…")

        def on_done():
            self.append_log("[INFO ] Selesai.")
            self.btn_send.setEnabled(True)

        self.worker = SendWorker(targets, port, self.selected_files)
        self.worker.log.connect(self.append_log)
        self.worker.done.connect(on_done)
        self.worker.start()

# ---------- Entrypoint ----------
def main():
    app = QApplication(sys.argv)
    w = LanDropApp()
    w.show()
    sys.exit(app.exec())

if __name__ == "__main__":
    main()