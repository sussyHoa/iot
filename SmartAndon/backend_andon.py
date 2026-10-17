"""
=============================================================================
 SMART ANDON SYSTEM - Backend Analytics Service
 Dịch vụ phân tích chỉ số sản xuất cho dây chuyền Line 1
=============================================================================

 Chức năng:
   1. Lắng nghe sự kiện trạng thái từ trạm ST01 qua MQTT
   2. Ghi nhật ký sự cố (Incident Log)
   3. Tính toán các chỉ số hiệu suất (KPIs):
      - MTTA (Mean Time To Acknowledge): Thời gian phản hồi trung bình
      - MTTR (Mean Time To Repair/Resolve): Thời gian khắc phục trung bình
      - Downtime: Tổng thời gian ngừng máy
   4. In báo cáo tổng hợp ra console

 Thư viện: paho-mqtt >= 2.0
 Cài đặt: pip install paho-mqtt
 Chạy:    python backend_andon.py
=============================================================================
"""

import json
import time
from datetime import datetime, timezone, timedelta

import paho.mqtt.client as mqtt

# =============================================================================
#  CẤU HÌNH MQTT
# =============================================================================
MQTT_BROKER = "broker.hivemq.com"
MQTT_PORT = 1883
TOPIC_STATUS = "andon/factory/line1/station1/status"

# Múi giờ Việt Nam (UTC+7)
VN_TZ = timezone(timedelta(hours=7))

# =============================================================================
#  BỘ NHỚ PHÂN TÍCH SỰ CỐ
# =============================================================================

class IncidentTracker:
    """
    Theo dõi và phân tích các sự cố trên dây chuyền.
    Mỗi sự cố (incident) được đánh dấu từ khi bắt đầu đến khi hoàn tất.
    """

    def __init__(self):
        # Sự cố đang diễn ra (key: station_id)
        self.active_incidents = {}

        # Danh sách tất cả sự cố đã hoàn tất
        self.completed_incidents = []

        # Bộ đếm sự cố
        self.incident_counter = 0

        # Trạng thái trước đó của mỗi trạm
        self.last_status = {}

    def _now(self):
        """Lấy thời gian hiện tại (UTC epoch seconds)."""
        return time.time()

    def _format_time(self, epoch):
        """Chuyển epoch timestamp sang chuỗi thời gian Việt Nam."""
        dt = datetime.fromtimestamp(epoch, tz=VN_TZ)
        return dt.strftime("%Y-%m-%d %H:%M:%S")

    def _format_duration(self, seconds):
        """Chuyển giây sang chuỗi phút:giây dễ đọc."""
        if seconds < 60:
            return f"{seconds:.1f} giây"
        minutes = int(seconds // 60)
        secs = seconds % 60
        return f"{minutes} phút {secs:.1f} giây"

    def on_status_change(self, station_id, new_status, issue_type):
        """
        Xử lý khi nhận được thay đổi trạng thái từ trạm.

        Luồng xử lý sự cố:
          NORMAL -> WARNING/EMERGENCY : Bắt đầu sự cố mới
          WARNING/EMERGENCY -> ACKNOWLEDGED : Ghi nhận thời điểm tiếp nhận (tính MTTA)
          Bất kỳ -> NORMAL : Kết thúc sự cố (tính Downtime, MTTR)
        """
        old_status = self.last_status.get(station_id, "NORMAL")
        self.last_status[station_id] = new_status

        # Bỏ qua nếu trạng thái không đổi
        if old_status == new_status:
            return

        now = self._now()

        # ----- BẮT ĐẦU SỰ CỐ MỚI -----
        if old_status == "NORMAL" and new_status in ("WARNING", "EMERGENCY"):
            self.incident_counter += 1
            incident = {
                "id": self.incident_counter,
                "station_id": station_id,
                "severity": new_status,
                "issue_type": issue_type,
                "t_start": now,
                "t_ack": None,
                "t_resolve": None,
                "mtta": None,
                "downtime": None,
            }
            self.active_incidents[station_id] = incident

            print("\n" + "=" * 70)
            print(f"🚨 SỰ CỐ MỚI #{incident['id']} - Trạm {station_id}")
            print(f"   Mức độ    : {new_status}")
            print(f"   Loại      : {issue_type}")
            print(f"   Thời điểm : {self._format_time(now)}")
            print("=" * 70)

        # ----- TIẾP NHẬN SỰ CỐ (ACK) -----
        elif new_status == "ACKNOWLEDGED":
            incident = self.active_incidents.get(station_id)
            if incident and incident["t_ack"] is None:
                incident["t_ack"] = now
                incident["mtta"] = now - incident["t_start"]
                incident["issue_type"] = issue_type  # Cập nhật IN_REPAIR

                print("\n" + "-" * 70)
                print(f"✅ TIẾP NHẬN SỰ CỐ #{incident['id']} - Trạm {station_id}")
                print(f"   MTTA (Thời gian phản hồi) : {self._format_duration(incident['mtta'])}")
                print(f"   Thời điểm ACK             : {self._format_time(now)}")
                print("-" * 70)

        # ----- KẾT THÚC SỰ CỐ (RESET -> NORMAL) -----
        elif new_status == "NORMAL":
            incident = self.active_incidents.pop(station_id, None)
            if incident:
                incident["t_resolve"] = now
                incident["downtime"] = now - incident["t_start"]
                self.completed_incidents.append(incident)

                print("\n" + "=" * 70)
                print(f"🔧 HOÀN TẤT SỰ CỐ #{incident['id']} - Trạm {station_id}")
                print(f"   Downtime tổng    : {self._format_duration(incident['downtime'])}")
                if incident["mtta"] is not None:
                    print(f"   MTTA (phản hồi)  : {self._format_duration(incident['mtta'])}")
                    mttr = incident["downtime"] - incident["mtta"]
                    print(f"   Thời gian sửa    : {self._format_duration(mttr)}")
                else:
                    print("   MTTA              : Chưa tiếp nhận (reset trực tiếp)")
                print("=" * 70)

                # In báo cáo tổng hợp sau mỗi sự cố hoàn tất
                self._print_summary()

        # ----- CHUYỂN ĐỔI SEVERITY (WARNING <-> EMERGENCY) -----
        elif old_status in ("WARNING", "EMERGENCY") and new_status in ("WARNING", "EMERGENCY"):
            incident = self.active_incidents.get(station_id)
            if incident:
                incident["severity"] = new_status
                incident["issue_type"] = issue_type
                print(f"\n⚠️  Thay đổi mức độ sự cố #{incident['id']}: {old_status} -> {new_status}")

    def _print_summary(self):
        """In báo cáo tổng hợp KPIs của dây chuyền."""
        completed = self.completed_incidents
        if not completed:
            return

        total = len(completed)
        total_downtime = sum(i["downtime"] for i in completed if i["downtime"])

        # Tính MTTA trung bình (chỉ tính các sự cố có ACK)
        ack_incidents = [i for i in completed if i["mtta"] is not None]
        avg_mtta = (sum(i["mtta"] for i in ack_incidents) / len(ack_incidents)
                    if ack_incidents else None)

        # Tính MTTR trung bình (Downtime trung bình = Mean Time To Resolve)
        avg_mttr = total_downtime / total if total > 0 else 0

        print("\n" + "╔" + "═" * 68 + "╗")
        print("║" + " BÁO CÁO TỔNG HỢP - DÂY CHUYỀN LINE 1".center(68) + "║")
        print("╠" + "═" * 68 + "╣")
        print(f"║  Tổng sự cố đã xử lý : {total:<42}║")
        print(f"║  Tổng Downtime        : {self._format_duration(total_downtime):<42}║")
        if avg_mtta is not None:
            print(f"║  MTTA trung bình      : {self._format_duration(avg_mtta):<42}║")
        else:
            print(f"║  MTTA trung bình      : {'N/A (chưa có ACK)':<42}║")
        print(f"║  MTTR trung bình      : {self._format_duration(avg_mttr):<42}║")
        print("╚" + "═" * 68 + "╝\n")


# =============================================================================
#  KHỞI TẠO BỘ THEO DÕI SỰ CỐ
# =============================================================================
tracker = IncidentTracker()


# =============================================================================
#  CALLBACK MQTT - Paho MQTT v2.x API
# =============================================================================

def on_connect(client, userdata, flags, reason_code, properties):
    """
    Callback khi kết nối broker thành công.
    API paho-mqtt v2.x: reason_code là đối tượng ReasonCode.
    """
    if reason_code == 0:
        print(f"\n[MQTT] ✅ Đã kết nối broker: {MQTT_BROKER}:{MQTT_PORT}")
        # Subscribe vào topic trạng thái
        client.subscribe(TOPIC_STATUS, qos=0)
        print(f"[MQTT] 📡 Đang lắng nghe: {TOPIC_STATUS}")
        print("[MQTT] Chờ sự kiện từ trạm ST01...\n")
    else:
        print(f"[MQTT] ❌ Kết nối thất bại, mã lỗi: {reason_code}")


def on_disconnect(client, userdata, flags, reason_code, properties):
    """Callback khi mất kết nối. Paho tự động reconnect nếu bật."""
    print(f"\n[MQTT] ⚠️  Mất kết nối broker (mã: {reason_code}). Đang thử kết nối lại...")


def on_message(client, userdata, msg):
    """
    Callback khi nhận được message từ topic status.
    Parse JSON và chuyển cho IncidentTracker xử lý.
    """
    try:
        payload = json.loads(msg.payload.decode("utf-8"))

        station_id = payload.get("station_id", "UNKNOWN")
        status = payload.get("status", "UNKNOWN")
        issue_type = payload.get("issue_type", "UNKNOWN")
        timestamp = payload.get("timestamp", 0)

        # Log message nhận được
        now_str = datetime.now(VN_TZ).strftime("%H:%M:%S")
        print(f"[{now_str}] 📩 {station_id} | Status: {status:<12} | Issue: {issue_type}")

        # Chuyển cho bộ theo dõi sự cố xử lý
        tracker.on_status_change(station_id, status, issue_type)

    except json.JSONDecodeError as e:
        print(f"[MQTT] ❌ Lỗi parse JSON: {e}")
    except Exception as e:
        print(f"[MQTT] ❌ Lỗi xử lý message: {e}")


# =============================================================================
#  HÀM CHÍNH
# =============================================================================

def main():
    """Khởi chạy Backend Analytics Service."""
    print("=" * 70)
    print("  SMART ANDON SYSTEM - Backend Analytics Service")
    print("  Dây chuyền: Line 1 | Trạm: ST01")
    print("  Broker: {}:{}".format(MQTT_BROKER, MQTT_PORT))
    print("=" * 70)

    # Khởi tạo MQTT Client (paho-mqtt v2.x API)
    # callback_api_version=mqtt.CallbackAPIVersion.VERSION2 là mặc định ở v2.x
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"andon-backend-{int(time.time()) % 10000}",
        protocol=mqtt.MQTTv311,
    )

    # Gán callback
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    # Bật auto-reconnect
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    # Kết nối broker
    try:
        print(f"\n[MQTT] Đang kết nối {MQTT_BROKER}:{MQTT_PORT}...")
        client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    except Exception as e:
        print(f"[MQTT] ❌ Không thể kết nối: {e}")
        print("[MQTT] Kiểm tra kết nối mạng và thử lại.")
        return

    # Chạy vòng lặp MQTT (blocking - chạy ngầm lắng nghe)
    try:
        print("[MQTT] 🚀 Backend đang chạy. Nhấn Ctrl+C để dừng.\n")
        client.loop_forever()
    except KeyboardInterrupt:
        print("\n\n[MQTT] 🛑 Đang dừng Backend Service...")
        tracker._print_summary()
        client.disconnect()
        print("[MQTT] Đã ngắt kết nối. Tạm biệt!\n")


if __name__ == "__main__":
    main()
