# Smart Andon System v3.2 — Hệ thống Nút bấm Andon Thông minh (Đa trạm)

Đồ án môn **Internet of Things** — Trường Đại học Công Thương TP.HCM (HUIT)  
- **GVHD:** Thầy Vũ Đức Thịnh  
- **Nhóm thực hiện:** Nguyễn Hoàng An • Nguyễn Gia Bảo • Đặng Thái Hòa  

Hệ thống giám sát và điều phối dừng chuyền sản xuất thời gian thực cho **4 trạm độc lập trên hai chuyền**:
- **`line1/ST01`**: Trạm Cấp phôi (Feeder Station)
- **`line1/ST02`**: Trạm Gia công CNC (Machining Station)
- **`line1/ST03`**: Trạm Đóng gói & QC (Assembly & QC Station)

- **`line2/ST01`**: Trạm Cấp phôi trên Line 2

**Tính năng chính:**
- Mô phỏng phần cứng **ESP32 + 3 nút bấm + 3 LED + Buzzer + LCD 16x2 I2C** trên Wokwi (lập trình dùng ngắt cho nút bấm và `millis()` cho chống dội, nháy đèn, lưu trạng thái chống mất điện vào Flash NVS).
- Truyền thông 2 chiều thời gian thực qua **MQTT Broker** (`broker.hivemq.com`) sử dụng **Wildcard Đa trạm** (`andon/factory/+/+/status` và `.../command`).
- Backend Python tự động tính chỉ số **MTTA, Downtime, MTTR, OEE Availability %**, tự động leo thang sự cố sau 60 giây, lưu bền vững vào **SQLite (`andon_history.db`)**.
- Giao diện Web SCADA hiển thị **thẻ Andon tạo động theo trạm**, **Biểu đồ phân tích nguyên nhân gốc (RCA Pareto)**, bộ lọc theo từng trạm và xuất báo cáo Excel **CSV**.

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
4. Đợi đến khi Terminal báo **`[SUCCESS]`** là đã tạo xong file `.pio/build/<env>/firmware.bin`.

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

## 4. Demo hai chuyền trên Wokwi

Chạy `pio run` trong thư mục `SmartAndon` để build cả bốn cấu hình. Mỗi mạch có một ESP32 với ba nút bấm, ba LED, còi và LCD. Mở từng thư mục bằng một cửa sổ VS Code riêng để chạy đồng thời.

| Chuyền / trạm | Thư mục Wokwi |
| --- | --- |
| `line1/ST01` | `SmartAndon/` |
| `line1/ST02` | `SmartAndon/sim_st02/` |
| `line1/ST03` | `SmartAndon/sim_st03/` |
| `line2/ST01` | `SmartAndon/sim_line2_st01/` |

| Nút | GPIO | Chức năng |
| --- | --- | --- |
| Đỏ | 14 | Báo lỗi máy |
| Cam | 12 | Báo thiếu nguyên liệu |
| Xanh lá | 27 | Reset cục bộ |

Trên dashboard, lọc theo chuyền và dùng ACK hoặc RESET trên thẻ của trạm tương ứng. Để kiểm tra hai trạm trùng mã, chạy cả `line1/ST01` và `line2/ST01`, báo lỗi ở cả hai rồi ACK và RESET từng trạm.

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
├── index.html            # Giao diện Web SCADA quản lý nhiều chuyền & biểu đồ Chart.js
├── requirements.txt      # Danh sách thư viện Python cần cài
└── README.md             # Tài liệu hướng dẫn cài đặt & sử dụng
```
