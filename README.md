# Smart Andon System v3.0 — Hệ thống Nút bấm Andon Thông minh (Đa trạm)

Đồ án môn **Internet of Things** — Trường Đại học Công Thương TP.HCM (HUIT)  
- **GVHD:** Thầy Vũ Đức Thịnh  
- **Nhóm thực hiện:** Nguyễn Hoàng An • Nguyễn Gia Bảo • Đặng Thái Hòa  

Hệ thống giám sát và điều phối dừng chuyền sản xuất thời gian thực cho **3 trạm độc lập trên Dây chuyền Line 1** (`ST01` Cấp phôi • `ST02` Gia công CNC • `ST03` Đóng gói & QC), tích hợp **Biểu đồ phân tích nguyên nhân gốc (RCA Pareto)** và lưu trữ bền vững bằng **SQLite**.

> **Lưu ý quan trọng:** Toàn bộ mã nguồn dự án nằm trong thư mục con **`SmartAndon/`**. Sau khi tải repo về, hãy dùng VS Code mở trực tiếp thư mục **`SmartAndon`**!

---

## 1. Điều kiện cần chuẩn bị trên máy mới (Chỉ làm 1 lần đầu)

1. **VS Code & 2 Extension bắt buộc:**
   - Mở VS Code $\rightarrow$ vào mục **Extensions (`Ctrl + Shift + X`)**, tìm và cài:
     - **`PlatformIO IDE`** (biên dịch code C++ cho ESP32)
     - **`Wokwi Simulator`** (chạy mô phỏng mạch phần cứng ESP32)
   - **Kích hoạt License Wokwi (miễn phí):** Nhấn `Ctrl + Shift + P` $\rightarrow$ gõ `Wokwi: Request a New License` $\rightarrow$ xác nhận trên trình duyệt.
2. **Python 3 & thư viện MQTT:**
   - Mở Terminal bên trong thư mục **`SmartAndon`** và chạy:
     ```bash
     pip install -r requirements.txt
     ```
     *(Hoặc gõ trực tiếp: `pip install paho-mqtt`)*
3. **Kết nối Internet:** Để ESP32 (Wokwi), Python Backend và Web SCADA kết nối tới `broker.hivemq.com`.

---

## 2. Bước Build Firmware ESP32 (Bắt buộc làm 1 lần sau khi tải từ GitHub)

Vì GitHub không lưu thư mục biên dịch `.pio`, sau khi tải code về máy mới bạn **phải Build 1 lần** để tạo file `firmware.bin` cho Wokwi:

1. Mở thư mục **`SmartAndon`** bằng VS Code (*File → Open Folder → chọn `SmartAndon`*).
2. Chờ PlatformIO khởi tạo xong (khoảng 10–30 giây ở lần đầu).
3. Bấm nút **Build (hình dấu tích ✓)** ở thanh trạng thái màu xanh dưới cùng VS Code *(hoặc chạy `pio run` trong Terminal)*.
4. Đợi Terminal báo **`[SUCCESS]`** là xong!

---

## 3. Hướng dẫn Khởi động Hệ thống (Đúng thứ tự 3 bước)

### Bước 1: Chạy Backend Python
Mở Terminal tại thư mục **`SmartAndon`** và chạy:
```bash
python backend_andon.py
```
> Chờ thấy dòng `[MQTT] ✅ Đã kết nối broker: broker.hivemq.com:1883` là thành công. Giữ nguyên cửa sổ này chạy ngầm.

### Bước 2: Chạy mô phỏng mạch ESP32 trên Wokwi
1. Mở file **`SmartAndon/diagram.json`** trong VS Code.
2. Bấm nút **Play (màu xanh lá)** ở góc trên mạch Wokwi.
3. Đợi 3–5 giây thấy **LED Xanh** sáng và LCD hiện `ST01: RUNNING`.

### Bước 3: Mở Giao diện Web SCADA
1. Click đúp mở file **`SmartAndon/index.html`** bằng Chrome hoặc Edge.
2. Thanh trên cùng hiện xanh lá **`Đã kết nối Broker HiveMQ thành công`** và **`⚡ ESP32 MULTI-NODE: ONLINE`** là sẵn sàng thao tác!

---

## 4. Chức năng 4 nút bấm trên Mạch Wokwi & Lệnh tiện ích

| Nút nhấn trên Wokwi | Chân ESP32 | Chức năng |
| :--- | :---: | :--- |
| **Nút Đỏ** (`MACHINE FAIL`) | `GPIO 14` | Báo động khẩn cấp **EMERGENCY** (LED Đỏ chớp 200ms, còi 1200Hz) |
| **Nút Cam** (`LOW MATERIAL`) | `GPIO 12` | Cảnh báo thiếu nguyên liệu **WARNING** (LED Vàng chớp 700ms, còi 600Hz) |
| **Nút Xanh lá** (`LOCAL RESET`) | `GPIO 27` | Reset cục bộ tại bàn máy đưa trạm về **NORMAL** |
| **Nút Xanh dương** (`SWITCH STATION`) | `GPIO 32` | Chuyển đổi trạm đang thao tác: **`ST01` → `ST02` → `ST03` → `ST01`** |

### Công cụ kiểm tra Database SQLite (`SmartAndon/view_db.py`):
```bash
python view_db.py          # Xem toàn bộ bảng sự cố đang lưu trong andon_history.db
python view_db.py --seed   # Nạp sẵn 6 sự cố mẫu cho cả 3 trạm (ST01, ST02, ST03)
python view_db.py --clear  # Xóa trắng dữ liệu CSDL để test lại từ đầu
```
