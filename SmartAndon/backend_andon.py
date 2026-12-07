"""
=============================================================================
 SMART ANDON SYSTEM - Backend Analytics Service (Giai đoạn 2 - v3.2)
 Quản lý Đa chuyền & Đa trạm (Multi-Line / Multi-Station Plug & Play)
=============================================================================
 Cải tiến Giai đoạn 2:
   1. Ánh xạ trạng thái & KPI theo khóa kết hợp (line_id, station_id)
   2. CSDL SQLite: bổ sung cột line_id, tạo bảng stations & chỉ mục theo trạm
      (bảo toàn 100% dữ liệu cũ trong andon_history.db)
   3. Đánh số thứ tự sự cố (incident_number) riêng cho từng trạm
   4. Kết hợp Last Will trên topic presence + Watchdog timer phát hiện trạm offline
   5. Leo thang 60s tách theo từng trạm + Gộp thông báo Telegram trong cửa sổ 3 giây
   6. Tách riêng topic history (chỉ gửi khi đóng sự cố) giảm tải băng thông analytics
   7. Thống kê chi tiết Nguyên nhân gốc (RCA Pareto) & So sánh MTTR giữa các trạm
=============================================================================
"""

import json
import os
import sqlite3
import sys
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

if sys.platform.startswith("win"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

import paho.mqtt.client as mqtt

# =============================================================================
#  CẤU HÌNH HỆ THỐNG & MQTT ĐA CHUYỀN / ĐA TRẠM
# =============================================================================
MQTT_BROKER = "broker.hivemq.com"
MQTT_PORT = 1883

# Wildcard đa chuyền & đa trạm: andon/factory/<line_id>/<station_topic>/...
TOPIC_STATUS_WILDCARD   = "andon/factory/+/+/status"
TOPIC_COMMAND_WILDCARD  = "andon/factory/+/+/command"
TOPIC_PRESENCE_WILDCARD = "andon/factory/+/+/presence"

# Tách riêng topic analytics (gửi định kỳ 5s, gọn nhẹ) và topic history (chỉ gửi khi đóng sự cố)
TOPIC_ANALYTICS = "andon/factory/analytics"
TOPIC_HISTORY   = "andon/factory/history"

ANALYTICS_INTERVAL    = 5
WATCHDOG_TIMEOUT      = int(os.getenv("WATCHDOG_TIMEOUT", "45"))     # 45s không heartbeat -> OFFLINE
ESCALATION_TIMEOUT    = int(os.getenv("ESCALATION_TIMEOUT", "60"))   # 60s chưa ACK -> Leo thang
TELEGRAM_BATCH_WINDOW = 3.0                                          # Cửa sổ 3s gộp cảnh báo chống spam

VN_TZ = timezone(timedelta(hours=7))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "andon_history.db")

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID   = os.getenv("TELEGRAM_CHAT_ID", "")

DEFAULT_STATIONS = [
    ("line1", "ST01"),
    ("line1", "ST02"),
    ("line1", "ST03"),
]


# =============================================================================
#  BỘ GỘP THÔNG BÁO TELEGRAM (BATCHING WINDOW 3 GIÂY CHỐNG SPAM)
# =============================================================================
class TelegramNotifier:
    """
    Gửi thông báo Telegram tức thời hoặc gộp nhiều cảnh báo sự cố
    xảy ra đồng thời trong cửa sổ 3 giây thành 1 tin nhắn tổng hợp.
    """

    def __init__(self, batch_window=TELEGRAM_BATCH_WINDOW):
        self.batch_window = batch_window
        self.lock = threading.Lock()
        self.pending_alerts = []
        self.timer = None

    def _send_now(self, title: str, message: str):
        full_text = f"<b>{title}</b>\n\n{message}\n\n<i>Thời gian: {datetime.now(VN_TZ).strftime('%Y-%m-%d %H:%M:%S')}</i>"
        if TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID:
            try:
                url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
                data = urllib.parse.urlencode({
                    "chat_id": TELEGRAM_CHAT_ID,
                    "text": full_text,
                    "parse_mode": "HTML"
                }).encode("utf-8")
                req = urllib.request.Request(url, data=data, method="POST")
                with urllib.request.urlopen(req, timeout=4):
                    pass
                print("[TELEGRAM] 🚀 Đã gửi cảnh báo Telegram thành công!")
            except Exception as e:
                print(f"[TELEGRAM] ⚠️ Lỗi kết nối Telegram API: {e}")
        else:
            print("\n" + "┌" + "─" * 70 + "┐")
            print(f"│ 📱 [TELEGRAM ALERT] {title[:48]:<48} │")
            print("├" + "─" * 70 + "┤")
            for line in message.splitlines():
                print(f"│   {line[:66]:<66} │")
            print("└" + "─" * 70 + "┘\n")

    def enqueue_incident_alert(self, line_id: str, station_id: str, inc_num: int, severity: str, issue_type: str):
        """Đưa cảnh báo sự cố vào hàng đợi gộp 3 giây để tránh spam khi nhiều trạm cùng báo lỗi."""
        with self.lock:
            self.pending_alerts.append({
                "line_id": line_id,
                "station_id": station_id,
                "inc_num": inc_num,
                "severity": severity,
                "issue_type": issue_type,
            })
            if self.timer is None:
                self.timer = threading.Timer(self.batch_window, self._flush_batch)
                self.timer.daemon = True
                self.timer.start()

    def _flush_batch(self):
        with self.lock:
            alerts = list(self.pending_alerts)
            self.pending_alerts.clear()
            self.timer = None

        if not alerts:
            return
        if len(alerts) == 1:
            a = alerts[0]
            self._send_now(
                f"🚨 SỰ CỐ #{a['inc_num']} - {a['line_id'].upper()}/{a['station_id']}",
                f"Chuyền: {a['line_id']} | Trạm: {a['station_id']}\nMức độ: {a['severity']}\nLoại lỗi: {a['issue_type']}"
            )
        else:
            lines = [
                f"• [{a['line_id'].upper()}/{a['station_id']}] Sự cố #{a['inc_num']}: {a['severity']} ({a['issue_type']})"
                for a in alerts
            ]
            self._send_now(
                f"🚨 CẢNH BÁO GỘP ({len(alerts)} TRẠM CÙNG LỖI TRONG 3s)",
                "\n".join(lines)
            )

    def send_direct(self, title: str, message: str):
        self._send_now(title, message)


notifier = TelegramNotifier()


# =============================================================================
#  CƠ SỞ DỮ LIỆU SQLITE (CỘT line_id + BẢNG stations + INDEX THEO TRẠM)
# =============================================================================
class AndonDatabase:
    def __init__(self, db_path=DB_PATH):
        self.db_path = db_path
        self.lock = threading.Lock()
        self._init_db()

    def _get_connection(self):
        conn = sqlite3.connect(self.db_path, timeout=10.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        return conn

    def _init_db(self):
        with self.lock:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                # 1. Bảng sự cố incidents (hỗ trợ cả dữ liệu cũ & cột line_id mới)
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS incidents (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        incident_number INTEGER NOT NULL,
                        line_id TEXT NOT NULL DEFAULT 'line1',
                        station_id TEXT NOT NULL,
                        severity TEXT NOT NULL,
                        issue_type TEXT NOT NULL,
                        t_start REAL NOT NULL,
                        t_ack REAL,
                        t_resolve REAL,
                        mtta REAL,
                        downtime REAL,
                        status TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL,
                        technician TEXT,
                        reason_code TEXT
                    );
                """)

                # Tự động migrate dữ liệu cũ (giữ nguyên toàn bộ bản ghi từ Giai đoạn 1)
                cursor.execute("PRAGMA table_info(incidents);")
                existing_cols = [r["name"] for r in cursor.fetchall()]
                if "line_id" not in existing_cols:
                    cursor.execute("ALTER TABLE incidents ADD COLUMN line_id TEXT DEFAULT 'line1';")
                    cursor.execute("UPDATE incidents SET line_id = 'line1' WHERE line_id IS NULL;")
                if "technician" not in existing_cols:
                    cursor.execute("ALTER TABLE incidents ADD COLUMN technician TEXT;")
                if "reason_code" not in existing_cols:
                    cursor.execute("ALTER TABLE incidents ADD COLUMN reason_code TEXT;")

                # 2. Bảng quản lý danh sách trạm (stations)
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS stations (
                        line_id TEXT NOT NULL,
                        station_id TEXT NOT NULL,
                        status TEXT NOT NULL DEFAULT 'NORMAL',
                        online INTEGER NOT NULL DEFAULT 1,
                        last_seen REAL NOT NULL,
                        PRIMARY KEY (line_id, station_id)
                    );
                """)

                # 3. Đánh chỉ mục tối ưu truy vấn theo (line_id, station_id, status)
                cursor.execute("""
                    CREATE INDEX IF NOT EXISTS idx_incidents_line_station
                    ON incidents (line_id, station_id, status);
                """)
                cursor.execute("""
                    CREATE INDEX IF NOT EXISTS idx_station_status
                    ON incidents (station_id, status);
                """)

                # Đăng ký sẵn 3 trạm mặc định nếu chưa có trong bảng stations
                now = time.time()
                for line_id, st_id in DEFAULT_STATIONS:
                    cursor.execute("""
                        INSERT OR IGNORE INTO stations (line_id, station_id, status, online, last_seen)
                        VALUES (?, ?, 'NORMAL', 1, ?);
                    """, (line_id, st_id, now))

                conn.commit()

    def upsert_station(self, line_id, station_id, status, online, last_seen):
        with self.lock:
            with self._get_connection() as conn:
                conn.execute("""
                    INSERT INTO stations (line_id, station_id, status, online, last_seen)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(line_id, station_id) DO UPDATE SET
                        status = excluded.status,
                        online = excluded.online,
                        last_seen = excluded.last_seen;
                """, (line_id, station_id, status, 1 if online else 0, last_seen))
                conn.commit()

    def load_all_stations(self):
        with self.lock:
            with self._get_connection() as conn:
                rows = conn.execute("SELECT line_id, station_id, status, online, last_seen FROM stations;").fetchall()
                return [dict(r) for r in rows]

    def insert_incident(self, incident_number, line_id, station_id, severity, issue_type, t_start, created_at):
        with self.lock:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    INSERT INTO incidents (
                        incident_number, line_id, station_id, severity, issue_type,
                        t_start, t_ack, t_resolve, mtta, downtime,
                        status, created_at, updated_at, technician, reason_code
                    ) VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, NULL, NULL, 'IN_PROGRESS', ?, ?, NULL, NULL);
                """, (incident_number, line_id, station_id, severity, issue_type, t_start, created_at, created_at))
                conn.commit()
                return cursor.lastrowid

    def update_acknowledge(self, db_id, t_ack, mtta, issue_type, updated_at, technician="KTV"):
        with self.lock:
            with self._get_connection() as conn:
                conn.execute("""
                    UPDATE incidents
                    SET t_ack = ?, mtta = ?, issue_type = ?, status = 'ACKNOWLEDGED', updated_at = ?, technician = ?
                    WHERE id = ?;
                """, (t_ack, mtta, issue_type, updated_at, technician, db_id))
                conn.commit()

    def update_resolve(self, db_id, t_resolve, downtime, updated_at, reason_code="Đã khắc phục"):
        with self.lock:
            with self._get_connection() as conn:
                conn.execute("""
                    UPDATE incidents
                    SET t_resolve = ?, downtime = ?, status = 'COMPLETED', updated_at = ?, reason_code = ?
                    WHERE id = ?;
                """, (t_resolve, downtime, updated_at, reason_code, db_id))
                conn.commit()

    def update_severity(self, db_id, severity, issue_type, updated_at):
        with self.lock:
            with self._get_connection() as conn:
                conn.execute("""
                    UPDATE incidents
                    SET severity = ?, issue_type = ?, updated_at = ?
                    WHERE id = ?;
                """, (severity, issue_type, updated_at, db_id))
                conn.commit()

    def load_completed_incidents(self):
        with self.lock:
            with self._get_connection() as conn:
                rows = conn.execute("""
                    SELECT id, incident_number, COALESCE(line_id, 'line1') AS line_id, station_id,
                           severity, issue_type, t_start, t_ack, t_resolve, mtta, downtime,
                           status, created_at, technician, reason_code
                    FROM incidents
                    WHERE status = 'COMPLETED'
                    ORDER BY id ASC;
                """).fetchall()
                results = []
                for r in rows:
                    results.append({
                        "db_id": r["id"],
                        "id": r["incident_number"],
                        "line_id": r["line_id"] or "line1",
                        "station_id": r["station_id"],
                        "severity": r["severity"],
                        "issue_type": r["issue_type"],
                        "t_start": r["t_start"],
                        "t_ack": r["t_ack"],
                        "t_resolve": r["t_resolve"],
                        "mtta": r["mtta"],
                        "downtime": r["downtime"],
                        "status": r["status"],
                        "created_at": r["created_at"],
                        "technician": r["technician"] or "KTV",
                        "reason_code": r["reason_code"] or "Khôi phục tại trạm",
                    })
                return results

    def load_active_incidents(self):
        with self.lock:
            with self._get_connection() as conn:
                rows = conn.execute("""
                    SELECT id, incident_number, COALESCE(line_id, 'line1') AS line_id, station_id,
                           severity, issue_type, t_start, t_ack, t_resolve, mtta, downtime,
                           status, created_at, technician, reason_code
                    FROM incidents
                    WHERE status IN ('IN_PROGRESS', 'ACKNOWLEDGED')
                    ORDER BY id ASC;
                """).fetchall()
                return [dict(r) for r in rows]

    def get_max_incident_number_per_station(self):
        """Lấy số thứ tự sự cố lớn nhất riêng cho từng cặp (line_id, station_id)."""
        with self.lock:
            with self._get_connection() as conn:
                rows = conn.execute("""
                    SELECT COALESCE(line_id, 'line1') AS line_id, station_id, MAX(incident_number) AS max_num
                    FROM incidents
                    GROUP BY COALESCE(line_id, 'line1'), station_id;
                """).fetchall()
                return {(r["line_id"], r["station_id"]): int(r["max_num"] or 0) for r in rows}


# =============================================================================
#  BỘ THEO DÕI SỰ CỐ ĐA CHUYỀN / ĐA TRẠM (KEYED BY (line_id, station_id))
# =============================================================================
class IncidentTracker:
    def __init__(self, db: AndonDatabase):
        self.db = db
        self.lock = threading.Lock()

        # Tất cả cấu trúc ánh xạ theo khóa kết hợp (line_id, station_id)
        self.known_stations = set(DEFAULT_STATIONS)
        self.active_incidents = {}
        self.completed_incidents = []
        self.station_counters = {}  # Đánh số incident_number riêng theo từng trạm

        self.last_status = {}
        self.last_issue = {}
        self.last_tech = {}
        self.station_offline = {}
        self.last_seen_hw = {}      # Dùng cho Watchdog timer phát hiện mất kết nối

        self.last_mtta = 0.0
        self.last_downtime = 0.0
        self.station_last_mtta = {}
        self.station_last_downtime = {}

        self.service_start_time = time.time()
        self._restore_from_database()

    def _now(self):
        return time.time()

    def _format_time(self, epoch):
        return datetime.fromtimestamp(epoch, tz=VN_TZ).strftime("%Y-%m-%d %H:%M:%S")

    def _format_duration(self, seconds):
        if seconds is None:
            return "N/A"
        if seconds < 60:
            return f"{seconds:.1f} giây"
        return f"{int(seconds // 60)} phút {seconds % 60:.1f} giây"

    def _ensure_station(self, line_id: str, station_id: str):
        key = (line_id, station_id)
        if key not in self.known_stations:
            self.known_stations.add(key)
            print(f"[PLUG & PLAY] ➕ Phát hiện trạm mới tự động: {line_id}/{station_id}")
        self.last_status.setdefault(key, "NORMAL")
        self.last_issue.setdefault(key, "NONE")
        self.last_tech.setdefault(key, "")
        self.station_offline.setdefault(key, False)
        self.station_counters.setdefault(key, 0)
        self.station_last_mtta.setdefault(key, 0.0)
        self.station_last_downtime.setdefault(key, 0.0)
        return key

    def _restore_from_database(self):
        with self.lock:
            for st_row in self.db.load_all_stations():
                self._ensure_station(st_row["line_id"], st_row["station_id"])

            self.station_counters.update(self.db.get_max_incident_number_per_station())
            self.completed_incidents = self.db.load_completed_incidents()

            for inc in self.completed_incidents:
                key = self._ensure_station(inc["line_id"], inc["station_id"])
                if inc.get("downtime") is not None:
                    self.last_downtime = float(inc["downtime"])
                    self.station_last_downtime[key] = float(inc["downtime"])
                if inc.get("mtta") is not None:
                    self.last_mtta = float(inc["mtta"])
                    self.station_last_mtta[key] = float(inc["mtta"])

            for row in self.db.load_active_incidents():
                key = self._ensure_station(row["line_id"], row["station_id"])
                inc = {
                    "db_id": row["id"],
                    "id": row["incident_number"],
                    "line_id": row["line_id"],
                    "station_id": row["station_id"],
                    "severity": row["severity"],
                    "issue_type": row["issue_type"],
                    "t_start": row["t_start"],
                    "t_ack": row["t_ack"],
                    "t_resolve": row["t_resolve"],
                    "mtta": row["mtta"],
                    "downtime": row["downtime"],
                    "status": row["status"],
                    "created_at": row["created_at"],
                    "technician": row["technician"] or "",
                    "reason_code": row["reason_code"] or "",
                    "escalated": False
                }
                self.active_incidents[key] = inc
                self.last_status[key] = inc["severity"] if inc["status"] == "IN_PROGRESS" else "ACKNOWLEDGED"
                self.last_issue[key] = inc["issue_type"]
                self.last_tech[key] = inc["technician"]

            print("\n" + "=" * 74)
            print("📦 [DATABASE PERSISTENCE] KHÔI PHỤC CSDL ĐA CHUYỀN / ĐA TRẠM (v3.2)")
            print(f"   File CSDL          : {self.db.db_path}")
            print(f"   Số trạm quản lý    : {len(self.known_stations)} ({', '.join(f'{l}/{s}' for l, s in sorted(self.known_stations))})")
            print(f"   Sự cố hoàn tất     : {len(self.completed_incidents)} bản ghi (bảo toàn 100%)")
            print("=" * 74 + "\n")

    def on_presence(self, line_id: str, station_id: str, online: bool):
        with self.lock:
            key = self._ensure_station(line_id, station_id)
            now = self._now()
            was_offline = self.station_offline.get(key, False)
            self.station_offline[key] = not online

            if online:
                self.last_seen_hw[key] = now
                if self.last_status.get(key) == "OFFLINE":
                    self.last_status[key] = "NORMAL"
                self.db.upsert_station(line_id, station_id, self.last_status[key], True, now)
                return was_offline
            else:
                self.last_seen_hw.setdefault(key, now)
                self.last_status[key] = "OFFLINE"
                self.db.upsert_station(line_id, station_id, "OFFLINE", False, now)
                print(f"\n[LWT/PRESENCE] ⚠️ TRẠM {line_id}/{station_id} ĐÃ MẤT KẾT NỐI (OFFLINE)!")
                notifier.send_direct(
                    f"⚠️ MẤT KẾT NỐI PHẦN CỨNG - {line_id.upper()}/{station_id}",
                    f"Thiết bị ESP32 tại {line_id}/{station_id} đã ngắt kết nối đột ngột (Last Will trên topic presence)."
                )
                return True

    def check_watchdog_and_escalation(self):
        """
        Kết hợp Watchdog timer phát hiện trạm mất heartbeat + Leo thang Telegram 60s tách theo từng trạm.
        """
        changed = False
        with self.lock:
            now = self._now()

            # 1. Watchdog timer: kiểm tra các trạm đã từng gửi tín hiệu phần cứng
            for key, last_ts in list(self.last_seen_hw.items()):
                if not self.station_offline.get(key, False) and (now - last_ts) > WATCHDOG_TIMEOUT:
                    line_id, station_id = key
                    self.station_offline[key] = True
                    self.last_status[key] = "OFFLINE"
                    self.db.upsert_station(line_id, station_id, "OFFLINE", False, last_ts)
                    changed = True
                    print(f"\n[WATCHDOG] ⏱️ TRẠM {line_id}/{station_id} quá {WATCHDOG_TIMEOUT}s không gửi heartbeat -> OFFLINE!")
                    notifier.send_direct(
                        f"⚠️ WATCHDOG OFFLINE - {line_id.upper()}/{station_id}",
                        f"Trạm {line_id}/{station_id} không phản hồi quá {WATCHDOG_TIMEOUT} giây."
                    )

            # 2. Auto-Escalation sau 60s tách riêng theo từng trạm
            for key, inc in self.active_incidents.items():
                if inc and inc.get("severity") == "EMERGENCY" and inc.get("t_ack") is None:
                    if not inc.get("escalated", False):
                        elapsed = now - inc["t_start"]
                        if elapsed >= ESCALATION_TIMEOUT:
                            inc["escalated"] = True
                            changed = True
                            line_id, station_id = key
                            print(f"\n🚨 [AUTO-ESCALATION] {line_id}/{station_id} sự cố #{inc['id']} quá {int(elapsed)}s chưa ACK!")
                            notifier.send_direct(
                                f"🚨 LEO THANG QUẢN ĐỐC - {line_id.upper()}/{station_id}",
                                f"Sự cố khẩn cấp #{inc['id']} ({inc['issue_type']}) tại {line_id}/{station_id} chưa có KTV tiếp nhận sau {int(elapsed)} giây!"
                            )
        return changed

    def on_status_change(self, line_id, station_id, new_status, issue_type="NONE", technician="", from_hardware=True):
        with self.lock:
            key = self._ensure_station(line_id, station_id)
            now = self._now()

            if from_hardware:
                self.last_seen_hw[key] = now
            self.station_offline[key] = False

            old_status = self.last_status.get(key, "NORMAL")
            self.last_status[key] = new_status
            self.last_issue[key] = issue_type
            if technician:
                self.last_tech[key] = technician
            elif new_status == "NORMAL":
                self.last_tech[key] = ""

            self.db.upsert_station(line_id, station_id, new_status, True, now)

            if old_status == new_status:
                return (False, False)

            time_str = self._format_time(now)

            # ----- 1. BẮT ĐẦU SỰ CỐ MỚI (Đánh số incident_number riêng từng trạm) -----
            if key not in self.active_incidents and new_status in ("WARNING", "EMERGENCY"):
                self.station_counters[key] = self.station_counters.get(key, 0) + 1
                incident_num = self.station_counters[key]

                db_id = self.db.insert_incident(
                    incident_number=incident_num,
                    line_id=line_id,
                    station_id=station_id,
                    severity=new_status,
                    issue_type=issue_type,
                    t_start=now,
                    created_at=time_str
                )

                incident = {
                    "db_id": db_id,
                    "id": incident_num,
                    "line_id": line_id,
                    "station_id": station_id,
                    "severity": new_status,
                    "issue_type": issue_type,
                    "t_start": now,
                    "t_ack": None,
                    "t_resolve": None,
                    "mtta": None,
                    "downtime": None,
                    "status": "IN_PROGRESS",
                    "created_at": time_str,
                    "technician": "",
                    "reason_code": "",
                    "escalated": False
                }
                self.active_incidents[key] = incident
                print(f"\n🚨 SỰ CỐ MỚI #{incident_num} [{line_id}/{station_id}] | {new_status} ({issue_type})")
                notifier.enqueue_incident_alert(line_id, station_id, incident_num, new_status, issue_type)
                return (True, False)

            # ----- 2. TIẾP NHẬN SỰ CỐ (ACK) -----
            elif new_status == "ACKNOWLEDGED":
                incident = self.active_incidents.get(key)
                if incident and incident["t_ack"] is None:
                    incident["t_ack"] = now
                    incident["mtta"] = now - incident["t_start"]
                    incident["issue_type"] = issue_type if issue_type != "NONE" else "IN_REPAIR"
                    incident["status"] = "ACKNOWLEDGED"
                    if technician:
                        incident["technician"] = technician
                    self.last_mtta = incident["mtta"]
                    self.station_last_mtta[key] = incident["mtta"]

                    self.db.update_acknowledge(
                        db_id=incident["db_id"],
                        t_ack=now,
                        mtta=incident["mtta"],
                        issue_type=incident["issue_type"],
                        technician=incident.get("technician", ""),
                        updated_at=time_str
                    )
                    print(f"✅ TIẾP NHẬN #{incident['id']} [{line_id}/{station_id}] | MTTA: {self._format_duration(incident['mtta'])}")
                    notifier.send_direct(
                        f"✅ TIẾP NHẬN #{incident['id']} - {line_id.upper()}/{station_id}",
                        f"KTV: {incident.get('technician') or 'KTV'}\nMTTA: {self._format_duration(incident['mtta'])}"
                    )
                    return (True, False)

            # ----- 3. KẾT THÚC SỰ CỐ (RESET -> NORMAL) -----
            elif new_status == "NORMAL":
                incident = self.active_incidents.pop(key, None)
                if incident:
                    incident["t_resolve"] = now
                    incident["downtime"] = now - incident["t_start"]
                    incident["status"] = "COMPLETED"
                    final_reason = incident.get("reason_code") or "Khôi phục tại trạm"
                    incident["reason_code"] = final_reason
                    self.last_downtime = incident["downtime"]
                    self.station_last_downtime[key] = incident["downtime"]

                    self.db.update_resolve(
                        db_id=incident["db_id"],
                        t_resolve=now,
                        downtime=incident["downtime"],
                        reason_code=final_reason,
                        updated_at=time_str
                    )
                    self.completed_incidents.append(incident)
                    print(f"🔧 HOÀN TẤT #{incident['id']} [{line_id}/{station_id}] | Downtime: {self._format_duration(incident['downtime'])}")
                    notifier.send_direct(
                        f"🔧 HOÀN TẤT #{incident['id']} - {line_id.upper()}/{station_id}",
                        f"Downtime: {self._format_duration(incident['downtime'])}\nNguyên nhân: {final_reason}"
                    )
                    return (True, True)  # (has_event, closed_incident)

            # ----- 4. NÂNG CẤP SEVERITY -----
            elif old_status in ("WARNING", "EMERGENCY") and new_status in ("WARNING", "EMERGENCY"):
                incident = self.active_incidents.get(key)
                if incident:
                    incident["severity"] = new_status
                    incident["issue_type"] = issue_type
                    self.db.update_severity(incident["db_id"], new_status, issue_type, time_str)
                    return (True, False)

            return (False, False)

    def record_hardware_command(self, line_id, station_id, command, reason_code):
        with self.lock:
            key = (line_id, station_id)
            if key not in self.last_seen_hw:
                return False
            incident = self.active_incidents.get(key)
            if command == "RESET" and incident and reason_code:
                incident["reason_code"] = reason_code
            # Only the device's status confirms that a hardware command took effect.
            return True

    def on_command(self, line_id, station_id, command, technician="", reason_code=""):
        with self.lock:
            key = self._ensure_station(line_id, station_id)
            now = self._now()
            time_str = self._format_time(now)

            if command == "ACKNOWLEDGE":
                if self.last_status.get(key) not in ("WARNING", "EMERGENCY"):
                    return False, False
                self.last_status[key] = "ACKNOWLEDGED"
                self.last_issue[key] = "IN_REPAIR"
                if technician:
                    self.last_tech[key] = technician
                self.db.upsert_station(line_id, station_id, "ACKNOWLEDGED", True, now)

                incident = self.active_incidents.get(key)
                if incident and incident["t_ack"] is None:
                    incident["t_ack"] = now
                    incident["mtta"] = now - incident["t_start"]
                    incident["status"] = "ACKNOWLEDGED"
                    if technician:
                        incident["technician"] = technician
                    self.last_mtta = incident["mtta"]
                    self.station_last_mtta[key] = incident["mtta"]

                    self.db.update_acknowledge(
                        db_id=incident["db_id"],
                        t_ack=now,
                        mtta=incident["mtta"],
                        issue_type=incident.get("issue_type", "IN_REPAIR"),
                        technician=incident.get("technician", ""),
                        updated_at=time_str
                    )
                    print(f"✅ [WEB] TIẾP NHẬN #{incident['id']} [{line_id}/{station_id}] | KTV: {technician} | MTTA: {self._format_duration(incident['mtta'])}")
                    notifier.send_direct(
                        f"✅ [WEB] TIẾP NHẬN #{incident['id']} - {line_id.upper()}/{station_id}",
                        f"KTV: {technician or 'Web Operator'}\nMTTA: {self._format_duration(incident['mtta'])}"
                    )
                    return (True, False)

            elif command == "RESET":
                self.last_status[key] = "NORMAL"
                self.last_issue[key] = "NONE"
                self.last_tech[key] = ""
                self.db.upsert_station(line_id, station_id, "NORMAL", True, now)

                incident = self.active_incidents.pop(key, None)
                if incident:
                    incident["t_resolve"] = now
                    incident["downtime"] = now - incident["t_start"]
                    incident["status"] = "COMPLETED"
                    final_reason = reason_code or "Khôi phục từ Web"
                    incident["reason_code"] = final_reason
                    self.last_downtime = incident["downtime"]
                    self.station_last_downtime[key] = incident["downtime"]

                    self.db.update_resolve(
                        db_id=incident["db_id"],
                        t_resolve=now,
                        downtime=incident["downtime"],
                        reason_code=final_reason,
                        updated_at=time_str
                    )
                    self.completed_incidents.append(incident)
                    print(f"🔧 [WEB] HOÀN TẤT #{incident['id']} [{line_id}/{station_id}] | Downtime: {self._format_duration(incident['downtime'])} | RCA: {final_reason}")
                    notifier.send_direct(
                        f"🔧 [WEB] HOÀN TẤT #{incident['id']} - {line_id.upper()}/{station_id}",
                        f"Downtime: {self._format_duration(incident['downtime'])}\nNguyên nhân: {final_reason}\nKTV: {incident.get('technician') or 'N/A'}"
                    )
                    return (True, True)

            return (False, False)

    def _build_reason_pareto(self, incidents):
        stats = {}
        total_items = len(incidents)
        for inc in incidents:
            raw = (inc.get("reason_code") or "").strip()
            reason = "Khôi phục tại trạm / Khác" if (not raw or raw == "Đã khắc phục") else raw
            dt = float(inc["downtime"]) if inc.get("downtime") is not None else 0.0
            if reason not in stats:
                stats[reason] = {"reason": reason, "count": 0, "downtime": 0.0}
            stats[reason]["count"] += 1
            stats[reason]["downtime"] += dt

        pareto = []
        for item in stats.values():
            pct = round((item["count"] / total_items) * 100.0, 1) if total_items > 0 else 0.0
            pareto.append({
                "reason": item["reason"],
                "count": item["count"],
                "downtime": round(item["downtime"], 1),
                "pct": pct
            })
        pareto.sort(key=lambda x: (-x["count"], -x["downtime"]))
        return pareto

    def get_analytics_payload(self):
        """
        Gói Analytics gọn nhẹ định kỳ 5s (KHÔNG nhồi mảng history nặng -> giảm tải ~90% băng thông).
        """
        with self.lock:
            now = self._now()
            completed = self.completed_incidents
            total_completed = len(completed)

            active_dts = [now - inc["t_start"] for inc in self.active_incidents.values() if inc]
            current_downtime = round(max(active_dts), 1) if active_dts else round(self.last_downtime, 1)
            mtta = round(self.last_mtta, 1)

            valid_dts = [i["downtime"] for i in completed if i.get("downtime") is not None]
            avg_mttr = round(sum(valid_dts) / len(valid_dts), 1) if valid_dts else 0.0

            total_incidents = total_completed + len(self.active_incidents)
            num_stations = max(1, len(self.known_stations))
            elapsed_service = max(1.0, now - self.service_start_time)
            accumulated_down = min(elapsed_service, (sum(valid_dts) + sum(active_dts)) / num_stations)
            availability = max(0.0, min(100.0, round(((elapsed_service - accumulated_down) / elapsed_service) * 100.0, 1)))
            escalated = any(inc.get("escalated", False) for inc in self.active_incidents.values() if inc)

            machine_fail_count = sum(1 for i in completed if i.get("issue_type") == "MACHINE_FAIL" or i.get("severity") == "EMERGENCY")
            material_low_count = sum(1 for i in completed if i.get("issue_type") == "MATERIAL_LOW" or i.get("severity") == "WARNING")
            for inc in self.active_incidents.values():
                if inc:
                    if inc.get("issue_type") == "MACHINE_FAIL" or inc.get("severity") == "EMERGENCY":
                        machine_fail_count += 1
                    elif inc.get("issue_type") == "MATERIAL_LOW" or inc.get("severity") == "WARNING":
                        material_low_count += 1

            reason_pareto = self._build_reason_pareto(completed)

            stations_summary = {}
            status_counts = {"NORMAL": 0, "WARNING": 0, "EMERGENCY": 0, "ACKNOWLEDGED": 0, "OFFLINE": 0}
            lines_summary = {}

            for key in sorted(self.known_stations):
                line_id, st_id = key
                st_completed = [i for i in completed if i["line_id"] == line_id and i["station_id"] == st_id]
                st_active = self.active_incidents.get(key)
                line = lines_summary.setdefault(line_id, {"completed": [], "active": []})
                line["completed"].extend(st_completed)
                if st_active:
                    line["active"].append(st_active)
                st_count = len(st_completed) + (1 if st_active else 0)
                st_dts = [i["downtime"] for i in st_completed if i.get("downtime") is not None]
                st_mttr = round(sum(st_dts) / len(st_dts), 1) if st_dts else 0.0
                st_curr_dt = round(now - st_active["t_start"], 1) if st_active else round(self.station_last_downtime.get(key, 0.0), 1)
                st_pareto = self._build_reason_pareto(st_completed)
                st_last_reason = next((i["reason_code"] for i in reversed(st_completed) if i.get("reason_code")), "")

                st_status = "OFFLINE" if self.station_offline.get(key, False) else self.last_status.get(key, "NORMAL")
                status_counts[st_status] = status_counts.get(st_status, 0) + 1

                compound_key = f"{line_id}/{st_id}"
                stations_summary[compound_key] = {
                    "key": compound_key,
                    "line_id": line_id,
                    "station_id": st_id,
                    "status": st_status,
                    "online": not self.station_offline.get(key, False),
                    "issue_type": self.last_issue.get(key, "NONE"),
                    "technician": self.last_tech.get(key, ""),
                    "active_downtime": round(now - st_active["t_start"], 1) if st_active else 0.0,
                    "current_downtime": st_curr_dt,
                    "mtta": round(self.station_last_mtta.get(key, 0.0), 1),
                    "avg_mttr": st_mttr,
                    "incident_count": st_count,
                    "escalated": st_active.get("escalated", False) if st_active else False,
                    "last_reason": st_last_reason,
                    "top_reason": st_pareto[0] if st_pareto else None,
                    "reason_pareto": st_pareto,
                }

            line_metrics = {}
            for line_id, line in lines_summary.items():
                closed = line["completed"]
                active = line["active"]
                acknowledged = [i["mtta"] for i in closed + active if i.get("mtta") is not None]
                downtimes = [i["downtime"] for i in closed if i.get("downtime") is not None]
                active_downtimes = [now - i["t_start"] for i in active]
                latest = max(closed, key=lambda i: i.get("t_resolve") or i["t_start"], default={})
                pareto = self._build_reason_pareto(closed)
                line_metrics[line_id] = {
                    "mtta": round(sum(acknowledged) / len(acknowledged), 1) if acknowledged else 0.0,
                    "avg_mttr": round(sum(downtimes) / len(downtimes), 1) if downtimes else 0.0,
                    "current_downtime": round(max(active_downtimes, default=latest.get("downtime") or 0.0), 1),
                    "total_downtime": round(sum(downtimes) + sum(active_downtimes), 1),
                    "incident_count": len(closed) + len(active),
                    "reason_pareto": pareto,
                    "top_reason": pareto[0] if pareto else None,
                }

            return {
                "current_downtime": current_downtime,
                "mtta": mtta,
                "avg_mttr": avg_mttr,
                "incident_count": total_incidents,
                "availability": availability,
                "escalated": escalated,
                "lines": sorted(lines_summary),
                "line_metrics": line_metrics,
                "status_counts": status_counts,
                "breakdown": {
                    "MACHINE_FAIL": machine_fail_count,
                    "MATERIAL_LOW": material_low_count
                },
                "reason_pareto": reason_pareto,
                "top_reason": reason_pareto[0] if reason_pareto else None,
                "stations": stations_summary
            }

    def get_history_payload(self):
        """Gói History riêng biệt (chỉ publish khi đóng sự cố / khởi động)."""
        with self.lock:
            recent = []
            for inc in self.completed_incidents[-25:]:
                recent.append({
                    "id": inc["id"],
                    "line_id": inc.get("line_id", "line1"),
                    "station_id": inc.get("station_id", "ST01"),
                    "severity": inc.get("severity", ""),
                    "issue_type": inc.get("issue_type", ""),
                    "technician": inc.get("technician", ""),
                    "reason_code": inc.get("reason_code", ""),
                    "downtime": round(inc["downtime"], 1) if inc.get("downtime") is not None else 0.0,
                    "mtta": round(inc["mtta"], 1) if inc.get("mtta") is not None else None,
                    "created_at": inc.get("created_at") or self._format_time(inc["t_start"]),
                    "status": "COMPLETED"
                })
            return {"recent_history": recent}


# =============================================================================
#  KHỞI TẠO & PUBLISH MQTT (TÁCH RIÊNG ANALYTICS & HISTORY)
# =============================================================================
db_instance = AndonDatabase(DB_PATH)
tracker = IncidentTracker(db_instance)
mqtt_client_ref = None


def publish_analytics():
    global mqtt_client_ref
    if mqtt_client_ref is None or not mqtt_client_ref.is_connected():
        return
    payload = tracker.get_analytics_payload()
    payload_json = json.dumps(payload, ensure_ascii=False)
    try:
        mqtt_client_ref.publish(TOPIC_ANALYTICS, payload_json, qos=0, retain=False)
        now_str = datetime.now(VN_TZ).strftime("%H:%M:%S")
        st_str = " ".join(f"{k}:{v['status']}" for k, v in payload["stations"].items())
        print(f"[{now_str}] 📊 Analytics ({len(payload_json)}B) [{st_str}] | MTTR: {payload['avg_mttr']}s")
    except Exception as e:
        print(f"[ANALYTICS] ❌ Lỗi publish: {e}")


def publish_history():
    """Chỉ publish lên topic history (retain=True) khi đóng sự cố hoặc khởi động -> tiết kiệm băng thông."""
    global mqtt_client_ref
    if mqtt_client_ref is None or not mqtt_client_ref.is_connected():
        return
    payload = tracker.get_history_payload()
    payload_json = json.dumps(payload, ensure_ascii=False)
    try:
        mqtt_client_ref.publish(TOPIC_HISTORY, payload_json, qos=0, retain=True)
        print(f"[HISTORY] 🗂️ Published {len(payload['recent_history'])} bản ghi lịch sử -> {TOPIC_HISTORY}")
    except Exception as e:
        print(f"[HISTORY] ❌ Lỗi publish: {e}")


def analytics_timer():
    while True:
        time.sleep(ANALYTICS_INTERVAL)
        tracker.check_watchdog_and_escalation()
        publish_analytics()


def extract_line_from_topic(topic: str, fallback="line1"):
    # Topic dạng: andon/factory/<line_id>/<station_topic>/<leaf>
    parts = topic.split("/")
    if len(parts) >= 5 and parts[0] == "andon" and parts[1] == "factory":
        return parts[2]
    return fallback


def station_topic_segment(station_id: str):
    if station_id.upper().startswith("ST") and station_id[2:].isdigit():
        return f"station{int(station_id[2:])}"
    return station_id.lower()


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print(f"\n[MQTT] ✅ Kết nối broker thành công: {MQTT_BROKER}:{MQTT_PORT}")
        client.subscribe(TOPIC_STATUS_WILDCARD, qos=0)
        client.subscribe(TOPIC_COMMAND_WILDCARD, qos=0)
        client.subscribe(TOPIC_PRESENCE_WILDCARD, qos=0)
        print(f"[MQTT] 📡 Subscribed: {TOPIC_STATUS_WILDCARD}")
        print(f"[MQTT] 📡 Subscribed: {TOPIC_COMMAND_WILDCARD}")
        print(f"[MQTT] 📡 Subscribed: {TOPIC_PRESENCE_WILDCARD}")
        publish_analytics()
        publish_history()
    else:
        print(f"[MQTT] ❌ Kết nối thất bại, mã lỗi: {reason_code}")


def on_disconnect(client, userdata, flags, reason_code, properties):
    print(f"\n[MQTT] ⚠️ Mất kết nối broker (mã: {reason_code}). Đang kết nối lại...")


def on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode("utf-8", errors="replace"))
    except Exception:
        return

    line_id = payload.get("line_id") or extract_line_from_topic(msg.topic, "line1")
    station_id = payload.get("station_id", "")
    if not station_id:
        return

    has_event = False
    closed_incident = False

    if msg.topic.endswith("/presence"):
        online = bool(payload.get("online", payload.get("status") != "OFFLINE"))
        has_event = tracker.on_presence(line_id, station_id, online)

    elif msg.topic.endswith("/status"):
        # Virtual stations broadcast for dashboard clients. Do not ingest our own echo.
        if payload.get("source") == "backend":
            return
        status = payload.get("status", "")
        issue_type = payload.get("issue_type", "NONE")
        technician = payload.get("technician", "")
        if status == "OFFLINE":
            has_event = tracker.on_presence(line_id, station_id, False)
        elif status:
            has_event, closed_incident = tracker.on_status_change(
                line_id, station_id, status, issue_type, technician=technician, from_hardware=True
            )

    elif msg.topic.endswith("/command"):
        command = payload.get("command", "")
        technician = payload.get("technician", "")
        reason_code = payload.get("reason_code", "")

        if tracker.record_hardware_command(line_id, station_id, command, reason_code):
            return

        if command in ("ACKNOWLEDGE", "RESET"):
            has_event, closed_incident = tracker.on_command(
                line_id, station_id, command, technician=technician, reason_code=reason_code
            )
            if has_event and mqtt_client_ref and mqtt_client_ref.is_connected():
                new_st = "ACKNOWLEDGED" if command == "ACKNOWLEDGE" else "NORMAL"
                st_payload = {
                    "line_id": line_id,
                    "station_id": station_id,
                    "status": new_st,
                    "issue_type": "IN_REPAIR" if new_st == "ACKNOWLEDGED" else "NONE",
                    "technician": technician,
                    "source": "backend"
                }
                t_seg = station_topic_segment(station_id)
                mqtt_client_ref.publish(f"andon/factory/{line_id}/{t_seg}/status", json.dumps(st_payload, ensure_ascii=False), qos=0)

        elif command in ("TRIGGER_WARNING", "TRIGGER_EMERGENCY"):
            new_st = "WARNING" if command == "TRIGGER_WARNING" else "EMERGENCY"
            issue = payload.get("issue_type") or ("MATERIAL_LOW" if new_st == "WARNING" else "MACHINE_FAIL")
            has_event, closed_incident = tracker.on_status_change(
                line_id, station_id, new_st, issue, from_hardware=False
            )
            if has_event and mqtt_client_ref and mqtt_client_ref.is_connected():
                st_payload = {
                    "line_id": line_id,
                    "station_id": station_id,
                    "status": new_st,
                    "issue_type": issue,
                    "timestamp": int(time.time()),
                    "source": "backend"
                }
                t_seg = station_topic_segment(station_id)
                mqtt_client_ref.publish(f"andon/factory/{line_id}/{t_seg}/status", json.dumps(st_payload, ensure_ascii=False), qos=0)

    if has_event:
        publish_analytics()
    if closed_incident:
        publish_history()


def main():
    global mqtt_client_ref
    print("=" * 74)
    print("  SMART ANDON SYSTEM - Backend Analytics Service v3.2 (Multi-Line/Station)")
    print(f"  Broker   : {MQTT_BROKER}:{MQTT_PORT}")
    print(f"  CSDL     : {DB_PATH} (bảng incidents + stations)")
    print(f"  Analytics: {TOPIC_ANALYTICS} (nhẹ, 5s/lần)")
    print(f"  History  : {TOPIC_HISTORY} (tách riêng, chỉ gửi khi đóng sự cố)")
    print("=" * 74)

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"andon-backend-v32-{int(time.time()) % 10000}",
        protocol=mqtt.MQTTv311,
    )
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    mqtt_client_ref = client

    try:
        client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    except Exception as e:
        print(f"[MQTT] ❌ Không thể kết nối: {e}")
        return

    threading.Thread(target=analytics_timer, daemon=True).start()
    try:
        print("[MQTT] 🚀 Backend v3.2 đang chạy. Nhấn Ctrl+C để dừng.\n")
        client.loop_forever()
    except KeyboardInterrupt:
        print("\n[MQTT] 🛑 Đã dừng Backend an toàn.")
        client.disconnect()


if __name__ == "__main__":
    main()
