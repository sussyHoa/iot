"""
=============================================================================
 SMART ANDON SYSTEM - Backend Analytics Service (Multi-Station v3.0)
 Dịch vụ phân tích chỉ số sản xuất Đa trạm (ST01, ST02, ST03) - Line 1
 Chuẩn đồ án IoT Capstone - Khoa CNTT - HUIT (Giai đoạn 2)
=============================================================================

 Chức năng:
   1. Lắng nghe sự kiện trạng thái Đa trạm qua MQTT Wildcard:
      andon/factory/line1/+/status (Hỗ trợ ST01, ST02, ST03)
   2. Lắng nghe lệnh điều khiển từ Web Dashboard:
      andon/factory/line1/+/command
   3. Tính toán tự động các chỉ số Lean Manufacturing cho từng trạm & toàn chuyền:
      - MTTA (Mean Time To Acknowledge) : Thời gian phản hồi sự cố
      - MTTR (Mean Time To Resolve)     : Thời gian khắc phục trung bình tích lũy
      - Downtime                        : Tổng thời gian ngừng máy theo sự cố & hiện tại
      - OEE Availability %              : Tỷ lệ khả dụng vận hành
   4. TÍCH HỢP CSDL SQLITE (andon_history.db):
      - Lưu trữ vĩnh viễn mọi bản ghi sự cố của tất cả các trạm (ST01, ST02, ST03)
      - Khôi phục dữ liệu lịch sử & bộ đếm khi restart service (không reset về 0)
   5. Publish định kỳ gói JSON analytics đa trạm lên topic .../analytics
=============================================================================
"""

import json
import os
import sqlite3
import sys
import threading
import time
from datetime import datetime, timedelta, timezone

if sys.platform.startswith("win"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

import paho.mqtt.client as mqtt

# =============================================================================
#  CẤU HÌNH HỆ THỐNG & MQTT ĐA TRẠM
# =============================================================================
MQTT_BROKER = "broker.hivemq.com"
MQTT_PORT = 1883

VALID_STATIONS = ("ST01", "ST02", "ST03")
STATION_TOPIC_MAP = {
    "ST01": "andon/factory/line1/station1/status",
    "ST02": "andon/factory/line1/station2/status",
    "ST03": "andon/factory/line1/station3/status",
}

# Wildcard Topics lắng nghe tất cả các trạm trên Line 1
TOPIC_STATUS_WILDCARD  = "andon/factory/line1/+/status"
TOPIC_COMMAND_WILDCARD = "andon/factory/line1/+/command"
TOPIC_ANALYTICS        = "andon/factory/line1/analytics"

ANALYTICS_INTERVAL = 5
VN_TZ = timezone(timedelta(hours=7))

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "andon_history.db")

# =============================================================================
#  CẤU HÌNH THÔNG BÁO TỨC THỜI TELEGRAM & LEO THANG SỰ CỐ (ESCALATION)
# =============================================================================
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
ESCALATION_TIMEOUT = int(os.getenv("ESCALATION_TIMEOUT", "60"))

import urllib.parse
import urllib.request


def send_telegram_notification(title: str, message: str):
    """
    Gửi tin nhắn cảnh báo tức thời qua Telegram Bot.
    Nếu chưa cấu hình Token/ChatID, in hộp thông báo giả lập trực quan trên Console.
    """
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
        print("\n" + "┌" + "─" * 68 + "┐")
        print(f"│ 📱 [TELEGRAM ALERT SIMULATOR] {title[:37]:<37} │")
        print("├" + "─" * 68 + "┤")
        for line in message.splitlines():
            print(f"│   {line[:64]:<64} │")
        print("└" + "─" * 68 + "┘\n")


# =============================================================================
#  LỚP QUẢN LÝ CƠ SỞ DỮ LIỆU SQLITE (DATABASE PERSISTENCE)
# =============================================================================

class AndonDatabase:
    """
    Quản lý lưu trữ và truy vấn CSDL SQLite cho hệ thống Andon Đa trạm.
    Bảo toàn dữ liệu lịch sử sự cố và các chỉ số tích lũy qua các lần restart.
    """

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
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS incidents (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        incident_number INTEGER NOT NULL,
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
                cursor.execute("""
                    CREATE INDEX IF NOT EXISTS idx_station_status 
                    ON incidents (station_id, status);
                """)
                cursor.execute("PRAGMA table_info(incidents);")
                existing_cols = [r["name"] for r in cursor.fetchall()]
                if "technician" not in existing_cols:
                    cursor.execute("ALTER TABLE incidents ADD COLUMN technician TEXT;")
                if "reason_code" not in existing_cols:
                    cursor.execute("ALTER TABLE incidents ADD COLUMN reason_code TEXT;")
                conn.commit()

    def insert_incident(self, incident_number, station_id, severity, issue_type, t_start, created_at):
        with self.lock:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    INSERT INTO incidents (
                        incident_number, station_id, severity, issue_type,
                        t_start, t_ack, t_resolve, mtta, downtime,
                        status, created_at, updated_at, technician, reason_code
                    ) VALUES (?, ?, ?, ?, ?, NULL, NULL, NULL, NULL, 'IN_PROGRESS', ?, ?, NULL, NULL);
                """, (incident_number, station_id, severity, issue_type, t_start, created_at, created_at))
                conn.commit()
                return cursor.lastrowid

    def update_acknowledge(self, db_id, t_ack, mtta, issue_type, updated_at, technician="KTV"):
        with self.lock:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    UPDATE incidents
                    SET t_ack = ?, mtta = ?, issue_type = ?, status = 'ACKNOWLEDGED', updated_at = ?, technician = ?
                    WHERE id = ?;
                """, (t_ack, mtta, issue_type, updated_at, technician, db_id))
                conn.commit()

    def update_resolve(self, db_id, t_resolve, downtime, updated_at, reason_code="Đã khắc phục"):
        with self.lock:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    UPDATE incidents
                    SET t_resolve = ?, downtime = ?, status = 'COMPLETED', updated_at = ?, reason_code = ?
                    WHERE id = ?;
                """, (t_resolve, downtime, updated_at, reason_code, db_id))
                conn.commit()

    def update_severity(self, db_id, severity, issue_type, updated_at):
        with self.lock:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    UPDATE incidents
                    SET severity = ?, issue_type = ?, updated_at = ?
                    WHERE id = ?;
                """, (severity, issue_type, updated_at, db_id))
                conn.commit()

    def load_completed_incidents(self, station_id=None):
        """Tải toàn bộ sự cố đã hoàn tất của mọi trạm (hoặc theo trạm cụ thể)."""
        with self.lock:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                if station_id:
                    cursor.execute("""
                        SELECT id, incident_number, station_id, severity, issue_type,
                               t_start, t_ack, t_resolve, mtta, downtime, status, created_at,
                               technician, reason_code
                        FROM incidents
                        WHERE station_id = ? AND status = 'COMPLETED'
                        ORDER BY id ASC;
                    """, (station_id,))
                else:
                    cursor.execute("""
                        SELECT id, incident_number, station_id, severity, issue_type,
                               t_start, t_ack, t_resolve, mtta, downtime, status, created_at,
                               technician, reason_code
                        FROM incidents
                        WHERE status = 'COMPLETED'
                        ORDER BY id ASC;
                    """)
                rows = cursor.fetchall()
                results = []
                for r in rows:
                    results.append({
                        "db_id": r["id"],
                        "id": r["incident_number"],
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
                        "technician": r["technician"] if "technician" in r.keys() and r["technician"] else "KTV",
                        "reason_code": r["reason_code"] if "reason_code" in r.keys() and r["reason_code"] else "Đã khắc phục",
                    })
                return results

    def load_active_incident(self, station_id):
        """Tải sự cố chưa hoàn tất của một trạm."""
        with self.lock:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT id, incident_number, station_id, severity, issue_type,
                           t_start, t_ack, t_resolve, mtta, downtime, status, created_at,
                           technician, reason_code
                    FROM incidents
                    WHERE station_id = ? AND status IN ('IN_PROGRESS', 'ACKNOWLEDGED')
                    ORDER BY id DESC LIMIT 1;
                """, (station_id,))
                r = cursor.fetchone()
                if r:
                    return {
                        "db_id": r["id"],
                        "id": r["incident_number"],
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
                        "technician": r["technician"] if "technician" in r.keys() and r["technician"] else "",
                        "reason_code": r["reason_code"] if "reason_code" in r.keys() and r["reason_code"] else "",
                    }
                return None

    def get_max_incident_number(self):
        with self.lock:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT MAX(incident_number) FROM incidents;")
                row = cursor.fetchone()
                if row and row[0] is not None:
                    return int(row[0])
                return 0


# =============================================================================
#  BỘ THEO DÕI VÀ PHÂN TÍCH SỰ CỐ ĐA TRẠM (MULTI-STATION INCIDENT TRACKER)
# =============================================================================

class IncidentTracker:
    """
    Bộ phân tích sự cố sản xuất Đa trạm (ST01, ST02, ST03) tích hợp SQLite.
    Theo dõi độc lập trạng thái, MTTA, Downtime, MTTR cho từng trạm và toàn dây chuyền.
    """

    def __init__(self, db: AndonDatabase):
        self.db = db
        self.lock = threading.Lock()

        # Sự cố đang diễn ra theo từng trạm (key: station_id)
        self.active_incidents = {}

        # Danh sách tất cả sự cố đã hoàn tất của mọi trạm
        self.completed_incidents = []

        # Bộ đếm sự cố tổng toàn dây chuyền
        self.incident_counter = 0

        # Trạng thái hiện tại của mỗi trạm
        self.last_status = {st: "NORMAL" for st in VALID_STATIONS}
        self.last_issue = {st: "NONE" for st in VALID_STATIONS}
        self.last_tech = {st: "" for st in VALID_STATIONS}

        # MTTA và Downtime gần nhất (toàn chuyền & từng trạm)
        self.last_mtta = 0.0
        self.last_downtime = 0.0
        self.station_last_mtta = {st: 0.0 for st in VALID_STATIONS}
        self.station_last_downtime = {st: 0.0 for st in VALID_STATIONS}

        self.service_start_time = time.time()
        self.is_hardware_offline = False

        self._restore_from_database()

    def _now(self):
        return time.time()

    def _format_time(self, epoch):
        dt = datetime.fromtimestamp(epoch, tz=VN_TZ)
        return dt.strftime("%Y-%m-%d %H:%M:%S")

    def _format_duration(self, seconds):
        if seconds is None:
            return "N/A"
        if seconds < 60:
            return f"{seconds:.1f} giây"
        minutes = int(seconds // 60)
        secs = seconds % 60
        return f"{minutes} phút {secs:.1f} giây"

    def _restore_from_database(self):
        """Khôi phục dữ liệu lịch sử của tất cả các trạm (ST01, ST02, ST03) từ SQLite."""
        with self.lock:
            self.incident_counter = self.db.get_max_incident_number()
            self.completed_incidents = self.db.load_completed_incidents()
            total_completed = len(self.completed_incidents)

            if total_completed > 0:
                last_inc = self.completed_incidents[-1]
                if last_inc.get("downtime") is not None:
                    self.last_downtime = float(last_inc["downtime"])

                for inc in reversed(self.completed_incidents):
                    if inc.get("mtta") is not None:
                        self.last_mtta = float(inc["mtta"])
                        break

                for st in VALID_STATIONS:
                    st_list = [i for i in self.completed_incidents if i.get("station_id") == st]
                    if st_list:
                        if st_list[-1].get("downtime") is not None:
                            self.station_last_downtime[st] = float(st_list[-1]["downtime"])
                        for inc in reversed(st_list):
                            if inc.get("mtta") is not None:
                                self.station_last_mtta[st] = float(inc["mtta"])
                                break

            for st in VALID_STATIONS:
                active = self.db.load_active_incident(st)
                if active:
                    self.active_incidents[st] = active
                    self.last_status[st] = active["severity"] if active["status"] == "IN_PROGRESS" else "ACKNOWLEDGED"
                    self.last_issue[st] = active.get("issue_type", "NONE")
                    self.last_tech[st] = active.get("technician", "")
                    print(f"[DB] ⚠️ Khôi phục sự cố dở dang #{active['id']} tại trạm {st} (Trạng thái: {active['status']})")

            print("\n" + "=" * 72)
            print("📦 [DATABASE PERSISTENCE] ĐÃ KHÔI PHỤC CSDL ĐA TRẠM (ST01, ST02, ST03)")
            print(f"   Đường dẫn CSDL        : {self.db.db_path}")
            print(f"   Tổng sự cố ghi nhận   : {self.incident_counter}")
            print(f"   Sự cố đã hoàn tất     : {total_completed}")
            for st in VALID_STATIONS:
                cnt = sum(1 for i in self.completed_incidents if i.get("station_id") == st)
                print(f"   - Trạm {st}           : {cnt} sự cố hoàn tất")
            print("=" * 72 + "\n")

    def on_hardware_offline(self, station_id="ALL"):
        with self.lock:
            self.is_hardware_offline = True
            target_stations = VALID_STATIONS if station_id == "ALL" else (station_id,)
            for st in target_stations:
                self.last_status[st] = "OFFLINE"
            print(f"\n[LWT] ⚠️ PHẦN CỨNG ĐA TRẠM ({station_id}) ĐÃ MẤT KẾT NỐI (OFFLINE)!")
            send_telegram_notification(
                f"⚠️ MẤT KẾT NỐI PHẦN CỨNG - {station_id}",
                f"Thiết bị ESP32 quản lý trạm ({station_id}) đã bị ngắt kết nối đột ngột (LWT)."
            )
            return True

    def check_escalation(self):
        """Kiểm tra leo thang sự cố (Auto-Escalation) cho tất cả các trạm đang có lỗi."""
        escalated_any = False
        with self.lock:
            now = self._now()
            for st, incident in self.active_incidents.items():
                if incident and incident.get("severity") == "EMERGENCY" and incident.get("t_ack") is None:
                    if not incident.get("escalated", False):
                        elapsed = now - incident["t_start"]
                        if elapsed >= ESCALATION_TIMEOUT:
                            incident["escalated"] = True
                            escalated_any = True
                            print("\n" + "!" * 72)
                            print(f"🚨 [AUTO-ESCALATION] SỰ CỐ #{incident['id']} TẠI TRẠM {st} CHƯA TIẾP NHẬN SAU {int(elapsed)}s!")
                            print("!" * 72 + "\n")
                            send_telegram_notification(
                                f"🚨 CẢNH BÁO LEO THANG CẤP QUẢN ĐỐC - TRẠM {st}",
                                f"Sự cố khẩn cấp #{incident['id']} ({incident['issue_type']}) tại trạm {st} chưa có KTV tiếp nhận sau {int(elapsed)} giây!"
                            )
        return escalated_any

    def on_status_change(self, station_id, new_status, issue_type="NONE", technician=""):
        if station_id not in VALID_STATIONS:
            return False

        with self.lock:
            self.is_hardware_offline = False
            old_status = self.last_status.get(station_id, "NORMAL")
            self.last_status[station_id] = new_status
            self.last_issue[station_id] = issue_type
            if technician:
                self.last_tech[station_id] = technician
            elif new_status == "NORMAL":
                self.last_tech[station_id] = ""

            if old_status == new_status:
                return False

            now = self._now()
            time_str = self._format_time(now)

            # ----- 1. BẮT ĐẦU SỰ CỐ MỚI -----
            if old_status in ("NORMAL", "OFFLINE") and new_status in ("WARNING", "EMERGENCY"):
                self.incident_counter += 1
                incident_num = self.incident_counter

                db_id = self.db.insert_incident(
                    incident_number=incident_num,
                    station_id=station_id,
                    severity=new_status,
                    issue_type=issue_type,
                    t_start=now,
                    created_at=time_str
                )

                incident = {
                    "db_id": db_id,
                    "id": incident_num,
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
                self.active_incidents[station_id] = incident

                print("\n" + "=" * 72)
                print(f"🚨 SỰ CỐ MỚI #{incident['id']} (DB ID: {db_id}) - Trạm {station_id}")
                print(f"   Mức độ    : {new_status}")
                print(f"   Loại      : {issue_type}")
                print(f"   Thời điểm : {time_str}")
                print("=" * 72)

                send_telegram_notification(
                    f"🚨 SỰ CỐ MỚI #{incident['id']} - Trạm {station_id}",
                    f"Trạm: {station_id}\nMức độ: {new_status}\nLoại lỗi: {issue_type}\nThời điểm: {time_str}"
                )
                return True

            # ----- 2. TIẾP NHẬN SỰ CỐ (ACK) -----
            elif new_status == "ACKNOWLEDGED":
                incident = self.active_incidents.get(station_id)
                if incident and incident["t_ack"] is None:
                    incident["t_ack"] = now
                    incident["mtta"] = now - incident["t_start"]
                    incident["issue_type"] = issue_type if issue_type != "NONE" else "IN_REPAIR"
                    incident["status"] = "ACKNOWLEDGED"
                    if technician:
                        incident["technician"] = technician
                    self.last_mtta = incident["mtta"]
                    self.station_last_mtta[station_id] = incident["mtta"]

                    self.db.update_acknowledge(
                        db_id=incident["db_id"],
                        t_ack=now,
                        mtta=incident["mtta"],
                        issue_type=incident["issue_type"],
                        technician=incident.get("technician", ""),
                        updated_at=time_str
                    )

                    print("\n" + "-" * 72)
                    print(f"✅ TIẾP NHẬN SỰ CỐ #{incident['id']} - Trạm {station_id}")
                    print(f"   Kỹ thuật viên : {incident.get('technician') or 'KTV'}")
                    print(f"   MTTA          : {self._format_duration(incident['mtta'])}")
                    print("-" * 72)

                    send_telegram_notification(
                        f"✅ TIẾP NHẬN SỰ CỐ #{incident['id']} - Trạm {station_id}",
                        f"Kỹ thuật viên: {incident.get('technician') or 'KTV'}\nMTTA: {self._format_duration(incident['mtta'])}"
                    )
                    return True

            # ----- 3. KẾT THÚC SỰ CỐ (RESET -> NORMAL) -----
            elif new_status == "NORMAL":
                incident = self.active_incidents.pop(station_id, None)
                if incident:
                    incident["t_resolve"] = now
                    incident["downtime"] = now - incident["t_start"]
                    incident["status"] = "COMPLETED"
                    self.last_downtime = incident["downtime"]
                    self.station_last_downtime[station_id] = incident["downtime"]

                    final_reason = incident.get("reason_code") or "Khôi phục tại trạm"
                    incident["reason_code"] = final_reason
                    self.db.update_resolve(
                        db_id=incident["db_id"],
                        t_resolve=now,
                        downtime=incident["downtime"],
                        reason_code=final_reason,
                        updated_at=time_str
                    )

                    self.completed_incidents.append(incident)

                    print("\n" + "=" * 72)
                    print(f"🔧 HOÀN TẤT SỰ CỐ #{incident['id']} - Trạm {station_id}")
                    print(f"   Downtime tổng : {self._format_duration(incident['downtime'])}")
                    print("=" * 72)

                    send_telegram_notification(
                        f"🔧 HOÀN TẤT SỰ CỐ #{incident['id']} - Trạm {station_id}",
                        f"Downtime tổng: {self._format_duration(incident['downtime'])}\nNguyên nhân: {incident.get('reason_code') or incident.get('issue_type')}"
                    )
                    self._print_summary()
                    return True

            # ----- 4. NÂNG CẤP SEVERITY (WARNING -> EMERGENCY) -----
            elif old_status in ("WARNING", "EMERGENCY") and new_status in ("WARNING", "EMERGENCY"):
                incident = self.active_incidents.get(station_id)
                if incident:
                    incident["severity"] = new_status
                    incident["issue_type"] = issue_type
                    self.db.update_severity(
                        db_id=incident["db_id"],
                        severity=new_status,
                        issue_type=issue_type,
                        updated_at=time_str
                    )
                    print(f"\n⚠️ Thay đổi mức độ sự cố #{incident['id']} tại trạm {station_id}: {old_status} -> {new_status}")
                    return True

            return False

    def on_command(self, station_id, command, technician="", reason_code=""):
        if station_id not in VALID_STATIONS:
            return False

        with self.lock:
            now = self._now()
            time_str = self._format_time(now)

            if command == "ACKNOWLEDGE":
                self.last_status[station_id] = "ACKNOWLEDGED"
                self.last_issue[station_id] = "IN_REPAIR"
                if technician:
                    self.last_tech[station_id] = technician
                incident = self.active_incidents.get(station_id)
                if incident and incident["t_ack"] is None:
                    incident["t_ack"] = now
                    incident["mtta"] = now - incident["t_start"]
                    incident["status"] = "ACKNOWLEDGED"
                    if technician:
                        incident["technician"] = technician
                    self.last_mtta = incident["mtta"]
                    self.station_last_mtta[station_id] = incident["mtta"]

                    self.db.update_acknowledge(
                        db_id=incident["db_id"],
                        t_ack=now,
                        mtta=incident["mtta"],
                        issue_type=incident.get("issue_type", "IN_REPAIR"),
                        technician=incident.get("technician", ""),
                        updated_at=time_str
                    )

                    print("\n" + "-" * 72)
                    print(f"✅ [CMD] TIẾP NHẬN SỰ CỐ #{incident['id']} - Trạm {station_id}")
                    print(f"   Kỹ thuật viên : {incident.get('technician')}")
                    print(f"   MTTA          : {self._format_duration(incident['mtta'])}")
                    print("-" * 72)

                    send_telegram_notification(
                        f"✅ [WEB] TIẾP NHẬN SỰ CỐ #{incident['id']} - Trạm {station_id}",
                        f"Kỹ thuật viên: {incident.get('technician') or 'Web Operator'}\nMTTA: {self._format_duration(incident['mtta'])}"
                    )
                    return True

            elif command == "RESET":
                self.last_status[station_id] = "NORMAL"
                self.last_issue[station_id] = "NONE"
                self.last_tech[station_id] = ""
                incident = self.active_incidents.pop(station_id, None)
                if incident:
                    incident["t_resolve"] = now
                    incident["downtime"] = now - incident["t_start"]
                    incident["status"] = "COMPLETED"
                    if reason_code:
                        incident["reason_code"] = reason_code
                    self.last_downtime = incident["downtime"]
                    self.station_last_downtime[station_id] = incident["downtime"]

                    self.db.update_resolve(
                        db_id=incident["db_id"],
                        t_resolve=now,
                        downtime=incident["downtime"],
                        reason_code=incident.get("reason_code", ""),
                        updated_at=time_str
                    )

                    self.completed_incidents.append(incident)

                    print("\n" + "=" * 72)
                    print(f"🔧 [CMD] HOÀN TẤT SỰ CỐ #{incident['id']} - Trạm {station_id}")
                    print(f"   Downtime tổng   : {self._format_duration(incident['downtime'])}")
                    print(f"   Nguyên nhân gốc : {incident.get('reason_code')}")
                    print("=" * 72)

                    send_telegram_notification(
                        f"🔧 [WEB] HOÀN TẤT SỰ CỐ #{incident['id']} - Trạm {station_id}",
                        f"Downtime tổng: {self._format_duration(incident['downtime'])}\nNguyên nhân gốc: {incident.get('reason_code') or incident.get('issue_type')}\nKỹ thuật viên: {incident.get('technician') or 'N/A'}"
                    )
                    self._print_summary()
                    return True

            return False

    def _build_reason_pareto(self, incidents):
        """Gom nhóm & xếp hạng các nguyên nhân gốc (RCA Pareto) theo số lần và tổng downtime."""
        stats = {}
        total_items = len(incidents)
        for inc in incidents:
            raw_reason = (inc.get("reason_code") or "").strip()
            if not raw_reason or raw_reason == "Đã khắc phục":
                reason = "Khôi phục tại trạm / Khác"
            else:
                reason = raw_reason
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
        Đóng gói payload JSON Analytics hỗ trợ cả Tổng quan Đa trạm (ALL) và từng trạm (ST01, ST02, ST03).
        """
        with self.lock:
            now = self._now()
            completed = self.completed_incidents
            total = len(completed)

            # 1. Tính current_downtime lớn nhất trong các sự cố đang mở (hoặc last_downtime)
            active_downtimes = [now - inc["t_start"] for inc in self.active_incidents.values() if inc]
            if active_downtimes:
                current_downtime = round(max(active_downtimes), 1)
            else:
                current_downtime = round(self.last_downtime, 1)

            mtta = round(self.last_mtta, 1)

            if total > 0:
                valid_downtimes = [i["downtime"] for i in completed if i.get("downtime") is not None]
                avg_mttr = round(sum(valid_downtimes) / len(valid_downtimes), 1) if valid_downtimes else 0.0
            else:
                avg_mttr = 0.0

            incident_count = self.incident_counter

            # 2. Tính OEE Availability toàn dây chuyền
            elapsed_service = max(1.0, now - self.service_start_time)
            total_history_downtime = sum(i["downtime"] for i in completed if i.get("downtime") is not None)
            active_total_down = sum(active_downtimes)
            accumulated_down = min(elapsed_service, (total_history_downtime + active_total_down) / len(VALID_STATIONS))
            availability = max(0.0, min(100.0, round(((elapsed_service - accumulated_down) / elapsed_service) * 100.0, 1)))

            escalated = any(inc.get("escalated", False) for inc in self.active_incidents.values() if inc)

            # 3. Phân loại nguyên nhân lỗi toàn dây chuyền
            machine_fail_count = sum(
                1 for i in completed
                if i.get("issue_type") == "MACHINE_FAIL" or i.get("severity") == "EMERGENCY"
            )
            material_low_count = sum(
                1 for i in completed
                if i.get("issue_type") == "MATERIAL_LOW" or i.get("severity") == "WARNING"
            )
            for inc in self.active_incidents.values():
                if inc:
                    if inc.get("issue_type") == "MACHINE_FAIL" or inc.get("severity") == "EMERGENCY":
                        machine_fail_count += 1
                    elif inc.get("issue_type") == "MATERIAL_LOW" or inc.get("severity") == "WARNING":
                        material_low_count += 1

            # 3b. Phân tích chi tiết Nguyên nhân gốc (RCA Pareto) toàn dây chuyền
            reason_pareto = self._build_reason_pareto(completed)

            # 4. Thống kê chi tiết từng trạm (ST01, ST02, ST03)
            stations_summary = {}
            station_breakdown = {}
            for st in VALID_STATIONS:
                st_completed = [i for i in completed if i.get("station_id") == st]
                st_active = self.active_incidents.get(st)
                st_count = len(st_completed) + (1 if st_active else 0)
                station_breakdown[st] = st_count

                st_dts = [i["downtime"] for i in st_completed if i.get("downtime") is not None]
                st_mttr = round(sum(st_dts) / len(st_dts), 1) if st_dts else 0.0
                st_curr_dt = round(now - st_active["t_start"], 1) if st_active else round(self.station_last_downtime.get(st, 0.0), 1)
                st_pareto = self._build_reason_pareto(st_completed)
                st_last_reason = ""
                for inc in reversed(st_completed):
                    rc = (inc.get("reason_code") or "").strip()
                    if rc:
                        st_last_reason = rc
                        break

                stations_summary[st] = {
                    "station_id": st,
                    "status": "OFFLINE" if self.is_hardware_offline else self.last_status.get(st, "NORMAL"),
                    "issue_type": self.last_issue.get(st, "NONE"),
                    "technician": self.last_tech.get(st, ""),
                    "active_downtime": round(now - st_active["t_start"], 1) if st_active else 0.0,
                    "current_downtime": st_curr_dt,
                    "mtta": round(self.station_last_mtta.get(st, 0.0), 1),
                    "avg_mttr": st_mttr,
                    "incident_count": st_count,
                    "escalated": st_active.get("escalated", False) if st_active else False,
                    "last_reason": st_last_reason,
                    "top_reason": st_pareto[0] if st_pareto else None,
                    "reason_pareto": st_pareto,
                }

            # 5. Danh sách 15 sự cố gần nhất của cả 3 trạm
            recent_history = []
            for inc in completed[-15:]:
                recent_history.append({
                    "id": inc["id"],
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

            return {
                "station_id": "ALL",
                "current_downtime": current_downtime,
                "mtta": mtta,
                "avg_mttr": avg_mttr,
                "incident_count": incident_count,
                "availability": availability,
                "escalated": escalated,
                "hardware_online": not self.is_hardware_offline,
                "breakdown": {
                    "MACHINE_FAIL": machine_fail_count,
                    "MATERIAL_LOW": material_low_count
                },
                "reason_pareto": reason_pareto,
                "top_reason": reason_pareto[0] if reason_pareto else None,
                "station_breakdown": station_breakdown,
                "stations": stations_summary,
                "recent_history": recent_history
            }

    def _print_summary(self):
        completed = self.completed_incidents
        if not completed:
            return

        total = len(completed)
        valid_downtimes = [i["downtime"] for i in completed if i.get("downtime") is not None]
        total_downtime = sum(valid_downtimes)

        ack_incidents = [i for i in completed if i.get("mtta") is not None]
        avg_mtta = (sum(i["mtta"] for i in ack_incidents) / len(ack_incidents)
                    if ack_incidents else None)
        avg_mttr = total_downtime / len(valid_downtimes) if valid_downtimes else 0.0

        print("\n" + "╔" + "═" * 68 + "╗")
        print("║" + " BÁO CÁO TỔNG HỢP ĐA TRẠM (ST01 - ST02 - ST03)".center(68) + "║")
        print("╠" + "═" * 68 + "╣")
        print(f"║  Tổng sự cố tích lũy : {self.incident_counter:<42}║")
        print(f"║  Sự cố đã hoàn tất   : {total:<42}║")
        print(f"║  Tổng Downtime       : {self._format_duration(total_downtime):<42}║")
        if avg_mtta is not None:
            print(f"║  MTTA trung bình     : {self._format_duration(avg_mtta):<42}║")
        else:
            print(f"║  MTTA trung bình     : {'N/A (chưa có ACK)':<42}║")
        print(f"║  MTTR trung bình     : {self._format_duration(avg_mttr):<42}║")
        st_counts = " | ".join(
            f"{st}: {sum(1 for i in completed if i.get('station_id') == st)}"
            for st in VALID_STATIONS
        )
        print(f"║  Phân bổ theo trạm   : {st_counts:<42}║")
        print("╚" + "═" * 68 + "╝\n")


# =============================================================================
#  KHỞI TẠO CSDL VÀ BỘ THEO DÕI SỰ CỐ TOÀN CỤC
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
        st_str = " ".join(f"{st}:{info['status']}" for st, info in payload["stations"].items())
        print(f"[{now_str}] 📊 Analytics [{st_str}] -> "
              f"MTTA: {payload['mtta']}s | MTTR: {payload['avg_mttr']}s | "
              f"Incidents: {payload['incident_count']}")
    except Exception as e:
        print(f"[ANALYTICS] ❌ Lỗi publish: {e}")


def analytics_timer():
    while True:
        time.sleep(ANALYTICS_INTERVAL)
        tracker.check_escalation()
        publish_analytics()


# =============================================================================
#  CALLBACK MQTT (PAHO MQTT v2.x)
# =============================================================================

def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print(f"\n[MQTT] ✅ Đã kết nối broker: {MQTT_BROKER}:{MQTT_PORT}")

        client.subscribe(TOPIC_STATUS_WILDCARD, qos=0)
        print(f"[MQTT] 📡 Đang lắng nghe Wildcard Status : {TOPIC_STATUS_WILDCARD}")

        client.subscribe(TOPIC_COMMAND_WILDCARD, qos=0)
        print(f"[MQTT] 📡 Đang lắng nghe Wildcard Command: {TOPIC_COMMAND_WILDCARD}")

        print("[MQTT] Chờ sự kiện từ các trạm ST01, ST02, ST03...\n")
        publish_analytics()
    else:
        print(f"[MQTT] ❌ Kết nối thất bại, mã lỗi: {reason_code}")


def on_disconnect(client, userdata, flags, reason_code, properties):
    print(f"\n[MQTT] ⚠️ Mất kết nối broker (mã: {reason_code}). Đang tự động kết nối lại...")


def on_message(client, userdata, msg):
    try:
        raw = msg.payload.decode("utf-8", errors="replace")
        payload = json.loads(raw)
    except Exception as e:
        print(f"[MQTT] ⚠️ Bỏ qua message không hợp lệ trên {msg.topic}: {e}")
        return

    now_str = datetime.now(VN_TZ).strftime("%H:%M:%S")
    has_event = False

    # 1. XỬ LÝ TOPIC STATUS (andon/factory/line1/+/status)
    if msg.topic.endswith("/status"):
        station_id = payload.get("station_id", "")
        status = payload.get("status", "")
        issue_type = payload.get("issue_type", "")
        technician = payload.get("technician", "")
        is_buffered = payload.get("buffered", False)

        if status == "OFFLINE":
            print(f"[{now_str}] ⚠️ CẢNH BÁO LWT: Phần cứng ESP32 ({station_id}) đã mất kết nối!")
            has_event = tracker.on_hardware_offline(station_id if station_id in VALID_STATIONS else "ALL")
        elif station_id in VALID_STATIONS and status:
            if is_buffered:
                print(f"[{now_str}] 📦 [OFFLINE SYNC] {station_id}: {status} ({issue_type})")
            else:
                print(f"[{now_str}] 📩 {station_id} | Status: {status:<12} | Issue: {issue_type:<12} | Tech: {technician or 'N/A'}")
            has_event = tracker.on_status_change(station_id, status, issue_type, technician=technician)

    # 2. XỬ LÝ TOPIC COMMAND (andon/factory/line1/+/command)
    elif msg.topic.endswith("/command"):
        command = payload.get("command", "")
        station_id = payload.get("station_id", "")
        technician = payload.get("technician", "")
        reason_code = payload.get("reason_code", "")

        if station_id not in VALID_STATIONS:
            return

        if command in ("ACKNOWLEDGE", "RESET"):
            has_event = tracker.on_command(station_id, command, technician=technician, reason_code=reason_code)

            if has_event and mqtt_client_ref is not None and mqtt_client_ref.is_connected():
                new_st = "ACKNOWLEDGED" if command == "ACKNOWLEDGE" else "NORMAL"
                st_payload = {
                    "station_id": station_id,
                    "status": new_st,
                    "issue_type": "IN_REPAIR" if new_st == "ACKNOWLEDGED" else "NONE",
                    "technician": technician
                }
                target_topic = STATION_TOPIC_MAP.get(station_id, "andon/factory/line1/station1/status")
                try:
                    mqtt_client_ref.publish(target_topic, json.dumps(st_payload, ensure_ascii=False), qos=0)
                except Exception as e:
                    print(f"[MQTT] ⚠️ Lỗi đồng bộ trạng thái: {e}")

        elif command in ("TRIGGER_WARNING", "TRIGGER_EMERGENCY"):
            new_st = "WARNING" if command == "TRIGGER_WARNING" else "EMERGENCY"
            issue = payload.get("issue_type") or ("MATERIAL_LOW" if new_st == "WARNING" else "MACHINE_FAIL")
            has_event = tracker.on_status_change(station_id, new_st, issue)
            if has_event and mqtt_client_ref is not None and mqtt_client_ref.is_connected():
                st_payload = {
                    "station_id": station_id,
                    "status": new_st,
                    "issue_type": issue,
                    "timestamp": int(time.time())
                }
                target_topic = STATION_TOPIC_MAP.get(station_id, "andon/factory/line1/station1/status")
                mqtt_client_ref.publish(target_topic, json.dumps(st_payload, ensure_ascii=False), qos=0)

    if has_event:
        publish_analytics()


def main():
    global mqtt_client_ref

    print("=" * 72)
    print("  SMART ANDON SYSTEM - Backend Analytics Service v3.0 (Multi-Station)")
    print("  Dây chuyền: Line 1 | Các trạm giám sát: ST01, ST02, ST03")
    print(f"  Broker:    {MQTT_BROKER}:{MQTT_PORT}")
    print(f"  CSDL:      {DB_PATH}")
    print(f"  Subscribe: {TOPIC_STATUS_WILDCARD}")
    print(f"             {TOPIC_COMMAND_WILDCARD}")
    print(f"  Publish:   {TOPIC_ANALYTICS}")
    print("=" * 72)

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"andon-backend-multi-{int(time.time()) % 10000}",
        protocol=mqtt.MQTTv311,
    )

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    client.reconnect_delay_set(min_delay=1, max_delay=30)
    mqtt_client_ref = client

    try:
        print(f"\n[MQTT] Đang kết nối {MQTT_BROKER}:{MQTT_PORT}...")
        client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    except Exception as e:
        print(f"[MQTT] ❌ Không thể kết nối: {e}")
        return

    timer_thread = threading.Thread(target=analytics_timer, daemon=True)
    timer_thread.start()
    print(f"[TIMER] ⏱️ Analytics Đa trạm publish mỗi {ANALYTICS_INTERVAL} giây")

    try:
        print("[MQTT] 🚀 Backend Đa trạm đang chạy. Nhấn Ctrl+C để dừng.\n")
        client.loop_forever()
    except KeyboardInterrupt:
        print("\n\n[MQTT] 🛑 Đang dừng Backend Service...")
        tracker._print_summary()
        client.disconnect()
        print("[MQTT] Đã ngắt kết nối an toàn. CSDL Đa trạm đã được bảo toàn!\n")


if __name__ == "__main__":
    main()
