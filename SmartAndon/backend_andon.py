"""
=============================================================================
 SMART ANDON SYSTEM - Backend Analytics Service
 Dịch vụ phân tích chỉ số sản xuất cho dây chuyền Line 1
 Chuẩn đồ án IoT Capstone - Khoa CNTT - HUIT (10/10 Standard)
=============================================================================

 Chức năng:
   1. Lắng nghe sự kiện trạng thái từ trạm ST01 (topic: .../status)
   2. Lắng nghe lệnh điều khiển từ Web Dashboard (topic: .../command)
   3. Tính toán tự động các chỉ số Lean Manufacturing:
      - MTTA (Mean Time To Acknowledge) : Thời gian phản hồi sự cố
      - MTTR (Mean Time To Resolve)     : Thời gian khắc phục trung bình tích lũy
      - Downtime                         : Tổng thời gian ngừng máy theo sự cố & hiện tại
   4. TÍCH HỢP CSDL SQLITE (andon_history.db):
      - Lưu trữ vĩnh viễn mọi bản ghi sự cố (vòng đời đầy đủ)
      - Khôi phục dữ liệu lịch sử & bộ đếm khi restart service (không reset về 0)
   5. Publish định kỳ gói JSON analytics lên topic .../analytics cho Web Dashboard
   6. In báo cáo trực quan ra console

 Thư viện: paho-mqtt >= 2.0 (Callback API v2), sqlite3 (Built-in)
 Cài đặt:  pip install paho-mqtt
 Chạy:     python backend_andon.py
=============================================================================
"""

import json
import os
import sqlite3
import sys
import threading
import time
from datetime import datetime, timedelta, timezone

# Đảm bảo console trên Windows không bị lỗi UnicodeEncodeError khi in emoji/tiếng Việt
if sys.platform.startswith("win"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

import paho.mqtt.client as mqtt

# =============================================================================
#  CẤU HÌNH HỆ THỐNG & MQTT - TUÂN THỦ DATA CONTRACT BẤT BIẾN
# =============================================================================
MQTT_BROKER = "broker.hivemq.com"
MQTT_PORT = 1883

# Danh sách Topic bất biến theo Hợp đồng dữ liệu
TOPIC_STATUS    = "andon/factory/line1/station1/status"
TOPIC_COMMAND   = "andon/factory/line1/station1/command"
TOPIC_ANALYTICS = "andon/factory/line1/analytics"

# Chu kỳ publish analytics định kỳ (giây)
ANALYTICS_INTERVAL = 5

# Múi giờ Việt Nam (UTC+7)
VN_TZ = timezone(timedelta(hours=7))

# Đường dẫn file CSDL SQLite lưu cùng thư mục với script
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "andon_history.db")

# =============================================================================
#  CẤU HÌNH THÔNG BÁO TỨC THỜI TELEGRAM & LEO THANG SỰ CỐ (ESCALATION)
# =============================================================================
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
ESCALATION_TIMEOUT = int(os.getenv("ESCALATION_TIMEOUT", "60"))  # Mặc định 60s để dễ nghiệm thu demo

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
            with urllib.request.urlopen(req, timeout=4) as resp:
                pass
            print(f"[TELEGRAM] 🚀 Đã gửi cảnh báo Telegram thành công!")
        except Exception as e:
            print(f"[TELEGRAM] ⚠️ Lỗi kết nối Telegram API: {e}")
    else:
        # Giả lập thông báo trực quan trên Console cho mục đích kiểm thử đồ án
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
    Quản lý lưu trữ và truy vấn CSDL SQLite cho hệ thống Andon.
    Bảo toàn dữ liệu lịch sử sự cố và các chỉ số tích lũy qua các lần restart.
    """

    def __init__(self, db_path=DB_PATH):
        self.db_path = db_path
        self.lock = threading.Lock()
        self._init_db()

    def _get_connection(self):
        """Tạo kết nối SQLite mới cho mỗi luồng để đảm bảo thread-safety."""
        conn = sqlite3.connect(self.db_path, timeout=10.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")  # Tăng hiệu năng ghi/đọc đồng thời
        return conn

    def _init_db(self):
        """Khởi tạo bảng incidents nếu chưa tồn tại, tự động cập nhật schema mở rộng."""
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
                # Tự động migrate thêm cột nếu file CSDL đã có từ trước
                cursor.execute("PRAGMA table_info(incidents);")
                existing_cols = [r["name"] for r in cursor.fetchall()]
                if "technician" not in existing_cols:
                    cursor.execute("ALTER TABLE incidents ADD COLUMN technician TEXT;")
                if "reason_code" not in existing_cols:
                    cursor.execute("ALTER TABLE incidents ADD COLUMN reason_code TEXT;")
                conn.commit()

    def insert_incident(self, incident_number, station_id, severity, issue_type, t_start, created_at):
        """Ghi nhận sự cố mới vào CSDL khi chuyển sang WARNING/EMERGENCY."""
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
        """Cập nhật thời điểm tiếp nhận ACK, MTTA và định danh Kỹ thuật viên vào CSDL."""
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
        """Cập nhật thời điểm giải quyết RESET, Downtime và Nguyên nhân lỗi vào CSDL."""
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
        """Cập nhật thay đổi mức độ sự cố (WARNING <-> EMERGENCY)."""
        with self.lock:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    UPDATE incidents
                    SET severity = ?, issue_type = ?, updated_at = ?
                    WHERE id = ?;
                """, (severity, issue_type, updated_at, db_id))
                conn.commit()

    def load_completed_incidents(self, station_id="ST01"):
        """Tải toàn bộ sự cố đã hoàn tất từ CSDL để phục hồi biến đếm và tính MTTR."""
        with self.lock:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT id, incident_number, station_id, severity, issue_type,
                           t_start, t_ack, t_resolve, mtta, downtime, status, created_at,
                           technician, reason_code
                    FROM incidents
                    WHERE station_id = ? AND status = 'COMPLETED'
                    ORDER BY id ASC;
                """, (station_id,))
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

    def load_active_incident(self, station_id="ST01"):
        """Tải sự cố chưa hoàn tất (nếu service bị restart đột ngột giữa chừng)."""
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
        """Lấy số thứ tự sự cố lớn nhất đã từng ghi nhận trong CSDL."""
        with self.lock:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT MAX(incident_number) FROM incidents;")
                row = cursor.fetchone()
                if row and row[0] is not None:
                    return int(row[0])
                return 0


# =============================================================================
#  BỘ THEO DÕI VÀ PHÂN TÍCH SỰ CỐ (INCIDENT TRACKER VỚI SQLITE)
# =============================================================================

class IncidentTracker:
    """
    Bộ phân tích sự cố sản xuất tích hợp CSDL SQLite.
    Theo dõi vòng đời: NORMAL -> WARNING/EMERGENCY -> ACKNOWLEDGED -> NORMAL
    Tính toán Lean KPIs: MTTA, Downtime, MTTR trung bình tích lũy từ CSDL.
    """

    def __init__(self, db: AndonDatabase):
        self.db = db
        self.lock = threading.Lock()

        # Sự cố đang diễn ra (key: station_id)
        self.active_incidents = {}

        # Danh sách tất cả sự cố đã hoàn tất (khôi phục từ CSDL)
        self.completed_incidents = []

        # Bộ đếm sự cố tổng (khôi phục từ CSDL, không bao giờ reset về 0)
        self.incident_counter = 0

        # Trạng thái trước đó của mỗi trạm (để phát hiện chuyển đổi)
        self.last_status = {}

        # MTTA gần nhất (giây) - cho hiển thị real-time
        self.last_mtta = 0.0

        # Downtime sự cố vừa qua (giây)
        self.last_downtime = 0.0

        # Thời điểm bắt đầu dịch vụ để tính toán chỉ số OEE Availability %
        self.service_start_time = time.time()
        self.is_hardware_offline = False

        # Tự động nạp dữ liệu từ SQLite khi khởi động
        self._restore_from_database()

    # -------------------------------------------------------------------------
    #  Hàm tiện ích format & khôi phục CSDL
    # -------------------------------------------------------------------------
    def _now(self):
        """Lấy thời gian hiện tại (UTC epoch seconds)."""
        return time.time()

    def _format_time(self, epoch):
        """Chuyển epoch timestamp sang chuỗi thời gian Việt Nam."""
        dt = datetime.fromtimestamp(epoch, tz=VN_TZ)
        return dt.strftime("%Y-%m-%d %H:%M:%S")

    def _format_duration(self, seconds):
        """Chuyển giây sang chuỗi phút:giây dễ đọc."""
        if seconds is None:
            return "N/A"
        if seconds < 60:
            return f"{seconds:.1f} giây"
        minutes = int(seconds // 60)
        secs = seconds % 60
        return f"{minutes} phút {secs:.1f} giây"

    def _restore_from_database(self):
        """Khôi phục dữ liệu lịch sử và bộ đếm từ SQLite khi khởi động."""
        with self.lock:
            # 1. Khôi phục số thứ tự sự cố lớn nhất
            max_num = self.db.get_max_incident_number()
            self.incident_counter = max_num

            # 2. Khôi phục danh sách sự cố đã hoàn tất
            self.completed_incidents = self.db.load_completed_incidents("ST01")
            total_completed = len(self.completed_incidents)

            # 3. Phục hồi chỉ số MTTA và Downtime gần nhất từ lịch sử
            if total_completed > 0:
                last_inc = self.completed_incidents[-1]
                if last_inc.get("downtime") is not None:
                    self.last_downtime = float(last_inc["downtime"])

                # Tìm MTTA gần nhất có giá trị hợp lệ
                for inc in reversed(self.completed_incidents):
                    if inc.get("mtta") is not None:
                        self.last_mtta = float(inc["mtta"])
                        break

            # 4. Kiểm tra xem có sự cố dở dang từ phiên chạy trước không
            active = self.db.load_active_incident("ST01")
            if active:
                station_id = active["station_id"]
                self.active_incidents[station_id] = active
                self.last_status[station_id] = active["severity"] if active["status"] == "IN_PROGRESS" else "ACKNOWLEDGED"
                print(f"[DB] ⚠️ Khôi phục sự cố dở dang #{active['id']} (Trạng thái: {active['status']})")

            # In thông báo khôi phục thành công ra màn hình
            print("\n" + "=" * 70)
            print("📦 [DATABASE PERSISTENCE] ĐÃ KHÔI PHỤC DỮ LIỆU TỪ SQLITE")
            print(f"   Đường dẫn CSDL        : {self.db.db_path}")
            print(f"   Tổng sự cố đã ghi nhận : {self.incident_counter}")
            print(f"   Sự cố đã hoàn tất     : {total_completed}")
            if total_completed > 0:
                valid_downtimes = [i["downtime"] for i in self.completed_incidents if i.get("downtime")]
                avg_mttr = sum(valid_downtimes) / len(valid_downtimes) if valid_downtimes else 0.0
                print(f"   MTTR trung bình từ DB : {self._format_duration(avg_mttr)}")
                print(f"   MTTA gần nhất từ DB   : {self._format_duration(self.last_mtta)}")
            print("=" * 70 + "\n")

    def on_hardware_offline(self, station_id="ST01"):
        """Ghi nhận sự cố mất kết nối phần cứng từ bản tin LWT."""
        with self.lock:
            self.is_hardware_offline = True
            self.last_status[station_id] = "OFFLINE"
            print(f"\n[LWT] ⚠️ PHẦN CỨNG TRẠM {station_id} ĐÃ MẤT KẾT NỐI (OFFLINE)!")
            send_telegram_notification(
                f"⚠️ MẤT KẾT NỐI PHẦN CỨNG - {station_id}",
                f"Thiết bị nút bấm tại trạm {station_id} đã bị ngắt kết nối đột ngột (Mất nguồn / Đứt cáp mạng LWT)."
            )
            return True

    def check_escalation(self, station_id="ST01"):
        """Kiểm tra sự cố khẩn cấp chưa được xử lý để tự động leo thang (Auto-Escalation)."""
        with self.lock:
            incident = self.active_incidents.get(station_id)
            if not incident:
                return False
            now = self._now()
            # Nếu sự cố EMERGENCY chưa có ai ACK và chưa leo thang
            if incident.get("severity") == "EMERGENCY" and incident.get("t_ack") is None:
                if not incident.get("escalated", False):
                    elapsed = now - incident["t_start"]
                    if elapsed >= ESCALATION_TIMEOUT:
                        incident["escalated"] = True
                        print("\n" + "!" * 70)
                        print(f"🚨 [AUTO-ESCALATION] SỰ CỐ #{incident['id']} CHƯA ĐƯỢC TIẾP NHẬN SAU {int(elapsed)}s!")
                        print(f"   Đang tự động leo thang cấp Quản đốc phân xưởng & gửi tin khẩn cấp...")
                        print("!" * 70 + "\n")
                        send_telegram_notification(
                            f"🚨 CẢNH BÁO LEO THANG CẤP QUẢN ĐỐC - {station_id}",
                            f"Sự cố khẩn cấp #{incident['id']} ({incident['issue_type']}) tại trạm {station_id} chưa có Kỹ thuật viên tiếp nhận sau {int(elapsed)} giây!\n👉 Yêu cầu Quản đốc phân xưởng can thiệp xử lý ngay!"
                        )
                        return True
            return False

    # -------------------------------------------------------------------------
    #  Xử lý thay đổi trạng thái từ ESP32 (Topic Status)
    # -------------------------------------------------------------------------
    def on_status_change(self, station_id, new_status, issue_type="NONE", technician=""):
        """
        Xử lý khi nhận được thay đổi trạng thái từ trạm ST01.

        Luồng xử lý sự cố:
          NORMAL -> WARNING/EMERGENCY       : Bắt đầu sự cố mới (ghi SQLite, alert Telegram)
          WARNING/EMERGENCY -> ACKNOWLEDGED : Ghi nhận ACK (tính MTTA, lưu KTV, update SQLite)
          Bất kỳ -> NORMAL                  : Kết thúc sự cố (tính Downtime, MTTR, lưu reason_code & update SQLite)
        """
        with self.lock:
            self.is_hardware_offline = False
            old_status = self.last_status.get(station_id, "NORMAL")
            self.last_status[station_id] = new_status

            # Bỏ qua nếu trạng thái không đổi (heartbeat lặp lại định kỳ)
            if old_status == new_status:
                return False

            now = self._now()
            time_str = self._format_time(now)

            # ----- BẮT ĐẦU SỰ CỐ MỚI -----
            if old_status == "NORMAL" and new_status in ("WARNING", "EMERGENCY"):
                self.incident_counter += 1
                incident_num = self.incident_counter

                # Ghi ngay vào CSDL SQLite để bảo toàn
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

                print("\n" + "=" * 70)
                print(f"🚨 SỰ CỐ MỚI #{incident['id']} (DB ID: {db_id}) - Trạm {station_id}")
                print(f"   Mức độ    : {new_status}")
                print(f"   Loại      : {issue_type}")
                print(f"   Thời điểm : {time_str}")
                print(f"   CSDL      : Đã lưu bản ghi vĩnh viễn vào andon_history.db")
                print("=" * 70)

                send_telegram_notification(
                    f"🚨 SỰ CỐ MỚI #{incident['id']} - Trạm {station_id}",
                    f"Mức độ: {new_status}\nLoại lỗi: {issue_type}\nThời điểm: {time_str}\nTrạng thái: Đang chờ Kỹ thuật viên tiếp nhận (ACK)..."
                )
                return True

            # ----- TIẾP NHẬN SỰ CỐ (ACK) -----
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

                    # Cập nhật CSDL SQLite
                    self.db.update_acknowledge(
                        db_id=incident["db_id"],
                        t_ack=now,
                        mtta=incident["mtta"],
                        issue_type=incident["issue_type"],
                        technician=incident.get("technician", ""),
                        updated_at=time_str
                    )

                    print("\n" + "-" * 70)
                    print(f"✅ TIẾP NHẬN SỰ CỐ #{incident['id']} - Trạm {station_id}")
                    if incident.get("technician"):
                        print(f"   Kỹ thuật viên             : {incident['technician']}")
                    print(f"   MTTA (Thời gian phản hồi) : {self._format_duration(incident['mtta'])}")
                    print(f"   Thời điểm ACK             : {time_str}")
                    print(f"   CSDL                      : Cập nhật MTTA thành công")
                    print("-" * 70)

                    send_telegram_notification(
                        f"✅ TIẾP NHẬN SỰ CỐ #{incident['id']} - Trạm {station_id}",
                        f"Kỹ thuật viên: {incident.get('technician') or 'KTV Trực Tiếp'}\nMTTA: {self._format_duration(incident['mtta'])}\nThời điểm: {time_str}"
                    )
                    return True

            # ----- KẾT THÚC SỰ CỐ (RESET -> NORMAL) -----
            elif new_status == "NORMAL":
                incident = self.active_incidents.pop(station_id, None)
                if incident:
                    incident["t_resolve"] = now
                    incident["downtime"] = now - incident["t_start"]
                    incident["status"] = "COMPLETED"
                    self.last_downtime = incident["downtime"]

                    # Cập nhật CSDL SQLite
                    self.db.update_resolve(
                        db_id=incident["db_id"],
                        t_resolve=now,
                        downtime=incident["downtime"],
                        reason_code=incident.get("reason_code", ""),
                        updated_at=time_str
                    )

                    self.completed_incidents.append(incident)

                    print("\n" + "=" * 70)
                    print(f"🔧 HOÀN TẤT SỰ CỐ #{incident['id']} - Trạm {station_id}")
                    print(f"   Downtime tổng    : {self._format_duration(incident['downtime'])}")
                    if incident.get("reason_code"):
                        print(f"   Nguyên nhân gốc  : {incident['reason_code']}")
                    if incident["mtta"] is not None:
                        print(f"   MTTA (phản hồi)  : {self._format_duration(incident['mtta'])}")
                        repair_time = incident["downtime"] - incident["mtta"]
                        print(f"   Thời gian sửa    : {self._format_duration(repair_time)}")
                    else:
                        print("   MTTA              : Chưa tiếp nhận (reset trực tiếp)")
                    print(f"   CSDL             : Đã chốt bản ghi COMPLETED vào andon_history.db")
                    print("=" * 70)

                    send_telegram_notification(
                        f"🔧 HOÀN TẤT SỰ CỐ #{incident['id']} - Trạm {station_id}",
                        f"Downtime tổng: {self._format_duration(incident['downtime'])}\nNguyên nhân gốc: {incident.get('reason_code') or incident.get('issue_type')}\nKỹ thuật viên: {incident.get('technician') or 'N/A'}"
                    )

                    # In báo cáo tổng hợp sau mỗi sự cố hoàn tất
                    self._print_summary()
                    return True

            # ----- CHUYỂN ĐỔI SEVERITY (WARNING <-> EMERGENCY) -----
            elif old_status in ("WARNING", "EMERGENCY") and new_status in ("WARNING", "EMERGENCY"):
                incident = self.active_incidents.get(station_id)
                if incident:
                    incident["severity"] = new_status
                    incident["issue_type"] = issue_type

                    # Cập nhật CSDL SQLite
                    self.db.update_severity(
                        db_id=incident["db_id"],
                        severity=new_status,
                        issue_type=issue_type,
                        updated_at=time_str
                    )

                    print(f"\n⚠️  Thay đổi mức độ sự cố #{incident['id']}: {old_status} -> {new_status}")
                    return True

            return False

    # -------------------------------------------------------------------------
    #  Xử lý lệnh từ Web Dashboard (Topic Command)
    # -------------------------------------------------------------------------
    def on_command(self, station_id, command, technician="", reason_code=""):
        """
        Xử lý lệnh ACKNOWLEDGE / RESET từ Web Dashboard.
        Đồng bộ cập nhật thời gian phản hồi, danh tính KTV, mã lỗi và lưu trữ CSDL.
        """
        with self.lock:
            now = self._now()
            time_str = self._format_time(now)

            if command == "ACKNOWLEDGE":
                self.last_status[station_id] = "ACKNOWLEDGED"
                incident = self.active_incidents.get(station_id)
                if incident and incident["t_ack"] is None:
                    incident["t_ack"] = now
                    incident["mtta"] = now - incident["t_start"]
                    incident["status"] = "ACKNOWLEDGED"
                    if technician:
                        incident["technician"] = technician
                    self.last_mtta = incident["mtta"]

                    self.db.update_acknowledge(
                        db_id=incident["db_id"],
                        t_ack=now,
                        mtta=incident["mtta"],
                        issue_type=incident.get("issue_type", "IN_REPAIR"),
                        technician=incident.get("technician", ""),
                        updated_at=time_str
                    )

                    print("\n" + "-" * 70)
                    print(f"✅ [CMD] TIẾP NHẬN SỰ CỐ #{incident['id']} - Trạm {station_id}")
                    if incident.get("technician"):
                        print(f"   Kỹ thuật viên             : {incident['technician']}")
                    print(f"   MTTA (Thời gian phản hồi) : {self._format_duration(incident['mtta'])}")
                    print(f"   Thời điểm ACK             : {time_str}")
                    print(f"   CSDL                      : Cập nhật MTTA thành công")
                    print("-" * 70)

                    send_telegram_notification(
                        f"✅ [WEB] TIẾP NHẬN SỰ CỐ #{incident['id']} - Trạm {station_id}",
                        f"Kỹ thuật viên: {incident.get('technician') or 'Web Operator'}\nMTTA: {self._format_duration(incident['mtta'])}\nThời điểm: {time_str}"
                    )
                    return True

            elif command == "RESET":
                self.last_status[station_id] = "NORMAL"
                incident = self.active_incidents.pop(station_id, None)
                if incident:
                    incident["t_resolve"] = now
                    incident["downtime"] = now - incident["t_start"]
                    incident["status"] = "COMPLETED"
                    if reason_code:
                        incident["reason_code"] = reason_code
                    self.last_downtime = incident["downtime"]

                    self.db.update_resolve(
                        db_id=incident["db_id"],
                        t_resolve=now,
                        downtime=incident["downtime"],
                        reason_code=incident.get("reason_code", ""),
                        updated_at=time_str
                    )

                    self.completed_incidents.append(incident)

                    print("\n" + "=" * 70)
                    print(f"🔧 [CMD] HOÀN TẤT SỰ CỐ #{incident['id']} - Trạm {station_id}")
                    print(f"   Downtime tổng    : {self._format_duration(incident['downtime'])}")
                    if incident.get("reason_code"):
                        print(f"   Nguyên nhân gốc  : {incident['reason_code']}")
                    if incident["mtta"] is not None:
                        print(f"   MTTA             : {self._format_duration(incident['mtta'])}")
                    print(f"   CSDL             : Đã lưu bản ghi COMPLETED vào andon_history.db")
                    print("=" * 70)

                    send_telegram_notification(
                        f"🔧 [WEB] HOÀN TẤT SỰ CỐ #{incident['id']} - Trạm {station_id}",
                        f"Downtime tổng: {self._format_duration(incident['downtime'])}\nNguyên nhân gốc: {incident.get('reason_code') or incident.get('issue_type')}\nKỹ thuật viên: {incident.get('technician') or 'N/A'}"
                    )

                    self._print_summary()
                    return True

            return False

    # -------------------------------------------------------------------------
    #  Tạo gói JSON analytics để publish lên MQTT
    # -------------------------------------------------------------------------
    def get_analytics_payload(self, station_id="ST01"):
        """
        Tạo payload JSON tuân thủ Data Contract mở rộng Smart Andon 4.0:
        {
          "station_id": "ST01",
          "current_downtime": <float giây>,
          "mtta": <float giây>,
          "avg_mttr": <float giây>,
          "incident_count": <int>,
          "availability": <float 0-100%>,
          "escalated": <bool>,
          "hardware_online": <bool>,
          "breakdown": { ... },
          "recent_history": [ ... ]
        }
        """
        with self.lock:
            completed = self.completed_incidents
            total = len(completed)

            # 1. current_downtime: Nếu đang có sự cố, tính thời gian thực trôi qua
            current_downtime = 0.0
            incident = self.active_incidents.get(station_id)
            if incident:
                current_downtime = round(self._now() - incident["t_start"], 1)
            elif self.last_downtime > 0:
                current_downtime = round(self.last_downtime, 1)

            # 2. mtta: Giá trị MTTA gần nhất
            mtta = round(self.last_mtta, 1)

            # 3. avg_mttr: Trung bình downtime của tất cả sự cố đã hoàn tất từ CSDL
            if total > 0:
                valid_downtimes = [i["downtime"] for i in completed if i.get("downtime") is not None]
                avg_mttr = round(sum(valid_downtimes) / len(valid_downtimes), 1) if valid_downtimes else 0.0
            else:
                avg_mttr = 0.0

            # 4. incident_count: Tổng số sự cố tích lũy từ CSDL
            incident_count = self.incident_counter

            # 5. Availability Rate (Tỷ lệ khả dụng máy móc / OEE Availability)
            elapsed_service = max(1.0, self._now() - self.service_start_time)
            total_history_downtime = sum(i["downtime"] for i in completed if i.get("downtime") is not None)
            active_downtime = (self._now() - incident["t_start"]) if incident else 0.0
            accumulated_down = min(elapsed_service, total_history_downtime + active_downtime)
            availability = max(0.0, min(100.0, round(((elapsed_service - accumulated_down) / elapsed_service) * 100.0, 1)))

            # 6. Trạng thái Leo thang (Escalation)
            escalated = incident.get("escalated", False) if incident else False

            # 7. Phân loại nguyên nhân lỗi cho Doughnut Chart
            machine_fail_count = sum(
                1 for i in completed
                if i.get("issue_type") == "MACHINE_FAIL" or i.get("severity") == "EMERGENCY"
            )
            material_low_count = sum(
                1 for i in completed
                if i.get("issue_type") == "MATERIAL_LOW" or i.get("severity") == "WARNING"
            )

            # Nếu đang có sự cố dở dang, cộng vào thống kê phân loại
            if incident:
                if incident.get("issue_type") == "MACHINE_FAIL" or incident.get("severity") == "EMERGENCY":
                    machine_fail_count += 1
                elif incident.get("issue_type") == "MATERIAL_LOW" or incident.get("severity") == "WARNING":
                    material_low_count += 1

            # 8. Danh sách 10 sự cố gần nhất từ CSDL cho Bar Chart & Bảng lịch sử
            recent_history = []
            for inc in completed[-10:]:
                recent_history.append({
                    "id": inc["id"],
                    "station_id": inc.get("station_id", station_id),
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
                "station_id": station_id,
                "current_downtime": current_downtime,
                "mtta": mtta,
                "avg_mttr": avg_mttr,
                "incident_count": incident_count,
                "availability": availability,
                "escalated": escalated,
                "hardware_online": not self.is_hardware_offline,
                # Dữ liệu mở rộng cho biểu đồ trực quan Chart.js
                "breakdown": {
                    "MACHINE_FAIL": machine_fail_count,
                    "MATERIAL_LOW": material_low_count
                },
                "recent_history": recent_history
            }

    # -------------------------------------------------------------------------
    #  In báo cáo tổng hợp KPIs ra Console
    # -------------------------------------------------------------------------
    def _print_summary(self):
        """In bảng báo cáo tổng hợp Lean KPIs ra console."""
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
        print("║" + " BÁO CÁO TỔNG HỢP LEAN KPIS - DÂY CHUYỀN LINE 1".center(68) + "║")
        print("╠" + "═" * 68 + "╣")
        print(f"║  Tổng sự cố tích lũy : {self.incident_counter:<42}║")
        print(f"║  Sự cố đã hoàn tất   : {total:<42}║")
        print(f"║  Tổng Downtime       : {self._format_duration(total_downtime):<42}║")
        if avg_mtta is not None:
            print(f"║  MTTA trung bình     : {self._format_duration(avg_mtta):<42}║")
        else:
            print(f"║  MTTA trung bình     : {'N/A (chưa có ACK)':<42}║")
        print(f"║  MTTR trung bình     : {self._format_duration(avg_mttr):<42}║")
        print(f"║  Lưu trữ CSDL SQLite : {'andon_history.db (Bảo toàn vĩnh viễn)':<42}║")
        print("╚" + "═" * 68 + "╝\n")


# =============================================================================
#  KHỞI TẠO CSDL VÀ BỘ THEO DÕI SỰ CỐ TOÀN CỤC
# =============================================================================
db_instance = AndonDatabase(DB_PATH)
tracker = IncidentTracker(db_instance)

# Biến toàn cục giữ tham chiếu MQTT client để publish analytics
mqtt_client_ref = None


# =============================================================================
#  HÀM PUBLISH ANALYTICS LÊN MQTT
# =============================================================================

def publish_analytics():
    """
    Đóng gói KPIs và publish lên topic analytics.
    Được gọi mỗi khi có sự kiện hoặc định kỳ bởi timer thread.
    """
    global mqtt_client_ref
    if mqtt_client_ref is None or not mqtt_client_ref.is_connected():
        return

    payload = tracker.get_analytics_payload("ST01")
    payload_json = json.dumps(payload, ensure_ascii=False)

    try:
        mqtt_client_ref.publish(TOPIC_ANALYTICS, payload_json, qos=0, retain=False)

        now_str = datetime.now(VN_TZ).strftime("%H:%M:%S")
        print(f"[{now_str}] 📊 Analytics -> Downtime: {payload['current_downtime']}s | "
              f"MTTA: {payload['mtta']}s | MTTR: {payload['avg_mttr']}s | "
              f"Incidents: {payload['incident_count']}")
    except Exception as e:
        print(f"[ANALYTICS] ❌ Lỗi publish: {e}")


def analytics_timer():
    """
    Timer thread:
    - Tự động kiểm tra leo thang (Auto-Escalation) cho sự cố khẩn cấp.
    - Publish analytics định kỳ mỗi ANALYTICS_INTERVAL giây.
    - Cập nhật current_downtime real-time khi có sự cố đang xảy ra.
    """
    while True:
        time.sleep(ANALYTICS_INTERVAL)
        # Kiểm tra tự động leo thang
        escalated = tracker.check_escalation("ST01")
        publish_analytics()


# =============================================================================
#  CALLBACK MQTT - Paho MQTT v2.x API (5 tham số)
# =============================================================================

def on_connect(client, userdata, flags, reason_code, properties):
    """
    Callback khi kết nối broker thành công.
    Subscribe vào CẢ HAI topic: status + command (theo Data Contract).
    """
    if reason_code == 0:
        print(f"\n[MQTT] ✅ Đã kết nối broker: {MQTT_BROKER}:{MQTT_PORT}")

        # Subscribe topic trạng thái từ ESP32
        client.subscribe(TOPIC_STATUS, qos=0)
        print(f"[MQTT] 📡 Đang lắng nghe: {TOPIC_STATUS}")

        # Subscribe topic lệnh từ Web Dashboard
        client.subscribe(TOPIC_COMMAND, qos=0)
        print(f"[MQTT] 📡 Đang lắng nghe: {TOPIC_COMMAND}")

        print("[MQTT] Chờ sự kiện từ trạm ST01...\n")

        # Gửi ngay 1 gói analytics khi kết nối thành công để Web Client có dữ liệu ngay
        publish_analytics()
    else:
        print(f"[MQTT] ❌ Kết nối thất bại, mã lỗi: {reason_code}")


def on_disconnect(client, userdata, flags, reason_code, properties):
    """Callback khi mất kết nối. Paho tự động reconnect nếu bật."""
    print(f"\n[MQTT] ⚠️ Mất kết nối broker (mã: {reason_code}). Đang tự động kết nối lại...")


def on_message(client, userdata, msg):
    """
    Callback xử lý mọi message từ cả 2 topic.
    Phân luồng xử lý theo topic nhận được.
    Có bảo vệ chống lỗi JSON khi nhận tin nhắn rác trên Broker công cộng.
    """
    try:
        raw = msg.payload.decode("utf-8", errors="replace")
        payload = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        print(f"[MQTT] ⚠️ Bỏ qua message không hợp lệ trên {msg.topic}: {e}")
        return
    except Exception as e:
        print(f"[MQTT] ❌ Lỗi xử lý message: {e}")
        return

    now_str = datetime.now(VN_TZ).strftime("%H:%M:%S")
    has_event = False

    # ---------------------------------------------------------------
    #  XỬ LÝ TOPIC STATUS (từ ESP32)
    # ---------------------------------------------------------------
    if msg.topic == TOPIC_STATUS:
        station_id = payload.get("station_id", "")
        status = payload.get("status", "")
        issue_type = payload.get("issue_type", "")
        technician = payload.get("technician", "")
        is_buffered = payload.get("buffered", False)

        if station_id != "ST01" or not status:
            return

        if status == "OFFLINE":
            print(f"[{now_str}] ⚠️ CẢNH BÁO LWT: Nút bấm ESP32 {station_id} đã mất kết nối (Hardware Offline)!")
            has_event = tracker.on_hardware_offline(station_id)
        else:
            if is_buffered:
                print(f"[{now_str}] 📦 [OFFLINE QUEUE SYNC] Nhận bản ghi đệm từ Flash ESP32: {status} ({issue_type})")
            else:
                print(f"[{now_str}] 📩 {station_id} | Status: {status:<12} | Issue: {issue_type} | Tech: {technician or 'N/A'}")
            has_event = tracker.on_status_change(station_id, status, issue_type, technician=technician)

    # ---------------------------------------------------------------
    #  XỬ LÝ TOPIC COMMAND (từ Web Dashboard)
    # ---------------------------------------------------------------
    elif msg.topic == TOPIC_COMMAND:
        command = payload.get("command", "")
        station_id = payload.get("station_id", "")
        technician = payload.get("technician", "")
        reason_code = payload.get("reason_code", "")

        if station_id != "ST01" or command not in ("ACKNOWLEDGE", "RESET"):
            return

        label = "TIẾP NHẬN SỰ CỐ" if command == "ACKNOWLEDGE" else "HOÀN TẤT BẢO TRÌ"
        has_event = tracker.on_command(station_id, command, technician=technician, reason_code=reason_code)

        # Đồng bộ trạng thái mới lên TOPIC_STATUS để Web Dashboard luôn cập nhật mượt mà
        if has_event and mqtt_client_ref is not None and mqtt_client_ref.is_connected():
            new_st = "ACKNOWLEDGED" if command == "ACKNOWLEDGE" else "NORMAL"
            st_payload = {
                "station_id": station_id,
                "status": new_st,
                "issue_type": "IN_REPAIR" if new_st == "ACKNOWLEDGED" else "NONE",
                "technician": technician
            }
            try:
                mqtt_client_ref.publish(TOPIC_STATUS, json.dumps(st_payload, ensure_ascii=False), qos=0)
            except Exception as e:
                print(f"[MQTT] ⚠️ Lỗi đồng bộ trạng thái: {e}")

    # Nếu có sự kiện mới -> publish analytics ngay lập tức
    if has_event:
        publish_analytics()


# =============================================================================
#  HÀM CHÍNH
# =============================================================================

def main():
    """Khởi chạy Backend Analytics Service."""
    global mqtt_client_ref

    print("=" * 70)
    print("  SMART ANDON SYSTEM - Backend Analytics Service v2.0")
    print("  Dây chuyền: Line 1 | Trạm giám sát: ST01")
    print(f"  Broker:    {MQTT_BROKER}:{MQTT_PORT}")
    print(f"  CSDL:      {DB_PATH}")
    print(f"  Subscribe: {TOPIC_STATUS}")
    print(f"             {TOPIC_COMMAND}")
    print(f"  Publish:   {TOPIC_ANALYTICS}")
    print("=" * 70)

    # Khởi tạo MQTT Client (paho-mqtt v2.x API)
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"andon-backend-{int(time.time()) % 10000}",
        protocol=mqtt.MQTTv311,
    )

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    client.reconnect_delay_set(min_delay=1, max_delay=30)
    mqtt_client_ref = client

    # Kết nối broker
    try:
        print(f"\n[MQTT] Đang kết nối {MQTT_BROKER}:{MQTT_PORT}...")
        client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    except Exception as e:
        print(f"[MQTT] ❌ Không thể kết nối: {e}")
        print("[MQTT] Kiểm tra kết nối mạng và thử lại.")
        return

    # Khởi động timer thread publish analytics định kỳ
    timer_thread = threading.Thread(target=analytics_timer, daemon=True)
    timer_thread.start()
    print(f"[TIMER] ⏱️ Analytics publish mỗi {ANALYTICS_INTERVAL} giây")

    # Chạy vòng lặp MQTT (blocking - chạy ngầm lắng nghe)
    try:
        print("[MQTT] 🚀 Backend đang chạy. Nhấn Ctrl+C để dừng.\n")
        client.loop_forever()
    except KeyboardInterrupt:
        print("\n\n[MQTT] 🛑 Đang dừng Backend Service...")
        tracker._print_summary()
        client.disconnect()
        print("[MQTT] Đã ngắt kết nối an toàn. CSDL đã được bảo toàn!\n")


if __name__ == "__main__":
    main()
