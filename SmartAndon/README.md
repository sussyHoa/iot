# Smart Andon System v3.0 — Hệ thống Nút bấm Andon Thông minh (Đa trạm)

Đồ án môn **Internet of Things** — Trường Đại học Công Thương TP.HCM (HUIT)  
- **GVHD:** Thầy Vũ Đức Thịnh  
- **Nhóm thực hiện:** Nguyễn Hoàng An • Nguyễn Gia Bảo • Đặng Thái Hòa  

Hệ thống giám sát và điều phối dừng chuyền sản xuất thời gian thực cho **3 trạm độc lập trên Dây chuyền Line 1**:
- **`ST01`**: Trạm Cấp phôi (Feeder Station)
- **`ST02`**: Trạm Gia công CNC (Machining Station)
- **`ST03`**: Trạm Đóng gói & QC (Assembly & QC Station)

**Tính năng chính:**
- Mô phỏng phần cứng **ESP32 + 4 nút bấm + 3 LED + Buzzer + LCD 16x2 I2C** trên Wokwi (lập trình Non-blocking 100% bằng `millis()`, lưu trạng thái chống mất điện vào Flash NVS).
- Truyền thông 2 chiều thời gian thực qua **MQTT Broker** (`broker.hivemq.com`) sử dụng **Wildcard Đa trạm** (`andon/factory/line1/+/status` và `.../command`).
- Backend Python tự động tính chỉ số **MTTA, Downtime, MTTR, OEE Availability %**, tự động leo thang sự cố sau 60 giây, lưu bền vững vào **SQLite (`andon_history.db`)**.
- Giao diện Web SCADA hiển thị **3 cột đèn tháp Andon**, **Biểu đồ phân tích nguyên nhân gốc (RCA Pareto)**, bộ lọc theo từng trạm và xuất báo cáo Excel **CSV**.

---

## 1. Điều kiện cần chuẩn bị trên máy mới (Chỉ làm 1 lần đầu)

Trước khi chạy trên máy tính mới tải code từ GitHub về, cần cài đủ **3 mục sau**:

1. **VS Code & 2 Extension bắt buộc:**
   - Mở VS Code $\rightarrow$ vào mục **Extensions (`Ctrl + Shift + X`)**, tìm và cài:
     - **`PlatformIO IDE`** (để biên dịch code C++ cho ESP32)
     - **`Wokwi Simulator`** (để chạy mô phỏng mạch điện tử)
   - **Kích hoạt License Wokwi (miễn phí):** Nhấn `Ctrl + Shift + P` $\rightarrow$ gõ `Wokwi: Request a New License` $\rightarrow$ đăng nhập xác nhận trên trình duyệt.
2. **Python 3 (3.10 trở lên) & thư viện MQTT:**
   - Mở Terminal trong thư mục `SmartAndon` và chạy lệnh:
     ```bash
     pip install -r requirements.txt
     ```
     *(Hoặc gõ trực tiếp: `pip install paho-mqtt`)*
3. **Kết nối Internet:**
   - Máy tính cần có mạng để ESP32 (Wokwi), Python Backend và Web Dashboard kết nối tới `broker.hivemq.com`.

---

## 2. Bước Build Firmware ESP32 (Bắt buộc làm 1 lần sau khi tải từ GitHub)

Vì GitHub không lưu thư mục biên dịch `.pio`, nên sau khi tải code về bạn **phải Build 1 lần** để tạo file `firmware.bin` cho Wokwi chạy:

1. Mở thư mục **`SmartAndon`** bằng VS Code.
2. Chờ PlatformIO khởi tạo xong (khoảng 10–30 giây ở lần đầu).
3. Bấm nút **Build (hình dấu tích ✓)** ở thanh trạng thái màu xanh dưới cùng VS Code *(hoặc gõ lệnh `pio run` trong Terminal)*.
4. Đợi đến khi Terminal báo **`[SUCCESS]`** là đã tạo xong file `.pio/build/esp32dev/firmware.bin`.

---

## 3. Hướng dẫn Khởi động Hệ thống (Đúng thứ tự 3 bước)

Mỗi lần mở lên demo hoặc kiểm thử, thực hiện theo đúng thứ tự **1 → 2 → 3**:

### Bước 1: Chạy Backend Python
Mở Terminal tại thư mục `SmartAndon` và chạy:
```bash
python backend_andon.py
```
> Khi thấy dòng `[MQTT] ✅ Đã kết nối broker: broker.hivemq.com:1883` và `Chờ sự kiện từ các trạm ST01, ST02, ST03...` là thành công. Giữ nguyên cửa sổ này chạy ngầm.

### Bước 2: Chạy mô phỏng mạch ESP32 trên Wokwi
1. Trong VS Code, mở file **`diagram.json`**.
2. Bấm nút **Play (màu xanh lá)** ở góc trên mạch Wokwi.
3. Đợi 3–5 giây thấy **LED Xanh** sáng và màn hình LCD hiện `ST01: RUNNING` / `Line1 - Cap Phoi`.

### Bước 3: Mở Giao diện Web SCADA
1. Click đúp mở file **`index.html`** bằng trình duyệt Chrome hoặc Edge.
2. Thanh trên cùng chuyển màu xanh lá báo **`Đã kết nối Broker HiveMQ thành công`** và **`⚡ ESP32 MULTI-NODE: ONLINE`** là sẵn sàng thao tác!

---

## 4. Cách thao tác trên Mạch Wokwi & Các lệnh tiện ích

### Chức năng 4 nút nhấn trên mạch Wokwi:
| Nút nhấn | Chân ESP32 | Chức năng |
| :--- | :---: | :--- |
| **Nút Đỏ** (`MACHINE FAIL`) | `GPIO 14` | Báo động khẩn cấp **EMERGENCY** (LED Đỏ chớp 200ms, còi 1200Hz) cho trạm đang chọn |
| **Nút Cam** (`LOW MATERIAL`) | `GPIO 12` | Cảnh báo thiếu nguyên liệu **WARNING** (LED Vàng chớp 700ms, còi 600Hz) |
| **Nút Xanh lá** (`LOCAL RESET`) | `GPIO 27` | Reset cục bộ tại bàn máy đưa trạm đang chọn về **NORMAL** |
| **Nút Xanh dương** (`SWITCH STATION`) | `GPIO 32` | Chuyển đổi trạm đang điều khiển trên mạch: **`ST01` → `ST02` → `ST03` → `ST01`** |

*(Ngoài ra: 3 LED Đỏ/Vàng/Xanh nối `GPIO 26 / 25 / 33`, Còi Buzzer nối `GPIO 13`, LCD 16x2 I2C nối `SDA: GPIO 21` và `SCL: GPIO 22`).*

### Các lệnh kiểm tra Database SQLite (`view_db.py`):
```bash
# Xem toàn bộ lịch sử sự cố đang lưu trong andon_history.db
python view_db.py

# Nạp sẵn 6 sự cố mẫu cho cả 3 trạm (ST01, ST02, ST03) để test biểu đồ
python view_db.py --seed

# Xóa trắng toàn bộ dữ liệu trong CSDL để test lại từ đầu
python view_db.py --clear
```

---

## 5. Cấu trúc thư mục dự án

```text
SmartAndon/
├── src/main.cpp          # Firmware ESP32 (FSM đa trạm ST01-ST03, MQTT, NVS Flash)
├── diagram.json          # Sơ đồ mạch phần cứng mô phỏng Wokwi
├── wokwi.toml            # Cấu hình trỏ Wokwi tới firmware PlatformIO
├── platformio.ini        # Khai báo board ESP32 và thư viện C++ phụ thuộc
├── backend_andon.py      # Dịch vụ Python tính KPIs, RCA Pareto & lưu SQLite
├── view_db.py            # Công cụ xem / seed / xóa Database SQLite
├── index.html            # Giao diện Web SCADA quản lý 3 trạm & biểu đồ Chart.js
├── requirements.txt      # Danh sách thư viện Python cần cài
└── README.md             # Tài liệu hướng dẫn cài đặt & sử dụng
```
