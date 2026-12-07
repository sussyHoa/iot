# Smart Andon System v3.2 — Hệ thống Nút bấm Andon Thông minh (Đa trạm)

Đồ án môn **Internet of Things** — Trường Đại học Công Thương TP.HCM (HUIT)  
- **GVHD:** Thầy Vũ Đức Thịnh  
- **Nhóm thực hiện:** Nguyễn Hoàng An • Nguyễn Gia Bảo • Đặng Thái Hòa  

Hệ thống giám sát và điều phối dừng chuyền sản xuất thời gian thực cho **4 trạm độc lập trên hai chuyền** (Line 1 có `ST01`, `ST02`, `ST03`; Line 2 có `ST01`), tích hợp **Biểu đồ phân tích nguyên nhân gốc (RCA Pareto)** và lưu trữ bền vững bằng **SQLite**.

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

### Công cụ kiểm tra Database SQLite (`SmartAndon/view_db.py`):
```bash
python view_db.py          # Xem toàn bộ bảng sự cố đang lưu trong andon_history.db
python view_db.py --seed   # Nạp sẵn 6 sự cố mẫu cho cả 3 trạm (ST01, ST02, ST03)
python view_db.py --clear  # Xóa trắng dữ liệu CSDL để test lại từ đầu
```
