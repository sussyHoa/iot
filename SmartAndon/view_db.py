"""
=============================================================================
  CÔNG CỤ KIỂM TRA & XEM CƠ SỞ DỮ LIỆU SQLITE ĐA CHUYỀN/TRẠM (v3.2)
  File CSDL: andon_history.db (Bảng incidents + bảng stations)
=============================================================================
Hướng dẫn sử dụng:
  - Xem danh sách sự cố:      python view_db.py
  - Tạo 6 sự cố mẫu đa trạm:  python view_db.py --seed
  - Xóa trắng CSDL để test:   python view_db.py --clear
"""

import os
import sys
import sqlite3

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "andon_history.db")


def format_duration(seconds):
    if seconds is None:
        return "—"
    sec = round(float(seconds), 1)
    if sec < 60:
        return f"{sec}s"
    return f"{int(sec // 60)}m {int(sec % 60)}s"


def get_connection():
    return sqlite3.connect(DB_PATH)


def show_database():
    if not os.path.exists(DB_PATH):
        print(f"\n❌ Chưa tìm thấy file CSDL tại: {DB_PATH}")
        return

    size_kb = os.path.getsize(DB_PATH) / 1024
    conn = get_connection()
    cur = conn.cursor()

    cur.execute("PRAGMA table_info(incidents);")
    cols = [r[1] for r in cur.fetchall()]
    has_line = "line_id" in cols

    if has_line:
        cur.execute("""
            SELECT incident_number, COALESCE(line_id, 'line1'), station_id, created_at,
                   severity, issue_type, technician, reason_code, mtta, downtime, status
            FROM incidents ORDER BY id ASC;
        """)
    else:
        cur.execute("""
            SELECT incident_number, 'line1', station_id, created_at,
                   severity, issue_type, technician, reason_code, mtta, downtime, status
            FROM incidents ORDER BY id ASC;
        """)
    rows = cur.fetchall()

    print("\n" + "=" * 120)
    print("   📊 CƠ SỞ DỮ LIỆU SMART ANDON v3.2 (SQLITE: andon_history.db)")
    print(f"   Vị trí file : {DB_PATH} ({size_kb:.1f} KB) | Tổng bản ghi: {len(rows)}")
    print("=" * 120)

    if not rows:
        print("\n   ℹ️  Chưa có sự cố nào trong CSDL.\n")
        conn.close()
        return

    print(f"{'#':<4} | {'Chuyền':<6} | {'Trạm':<5} | {'Thời điểm':<19} | {'Mức độ':<9} | {'Loại lỗi':<12} | {'KTV phụ trách':<18} | {'Nguyên nhân':<15} | {'MTTA':<6} | {'Downtime':<8} | {'Trạng thái':<10}")
    print("-" * 120)

    total_down = 0.0
    valid_mtta = []
    completed = 0
    for r in rows:
        tech = (r[6] or "—")
        if len(tech) > 17:
            tech = tech[:16] + "…"
        reason = (r[7] or "—")
        if len(reason) > 14:
            reason = reason[:13] + "…"
        if r[8] is not None:
            valid_mtta.append(float(r[8]))
        if r[9] is not None:
            total_down += float(r[9])
        if r[10] == "COMPLETED":
            completed += 1
        print(f"#{r[0]:<3} | {r[1]:<6} | {r[2]:<5} | {(r[3] or '—'):<19} | {r[4]:<9} | {r[5]:<12} | {tech:<18} | {reason:<15} | {format_duration(r[8]):<6} | {format_duration(r[9]):<8} | {r[10]:<10}")

    print("-" * 120)
    avg_mtta = sum(valid_mtta) / len(valid_mtta) if valid_mtta else 0.0
    avg_mttr = total_down / completed if completed > 0 else 0.0
    print(f"📈 TỔNG KẾT: Tổng Downtime: {format_duration(total_down)} | MTTA TB: {format_duration(avg_mtta)} | MTTR TB: {format_duration(avg_mttr)}")
    print("=" * 120 + "\n")
    conn.close()


def seed_database():
    conn = get_connection()
    cur = conn.cursor()
    sample_incidents = [
        (1, "line1", "ST01", "WARNING", "MATERIAL_LOW", 1729000000.0, 1729000015.0, 1729000045.0, 15.0, 45.0, "COMPLETED", "2026-12-01 08:15:20", "2026-12-01 08:16:05", "Đặng Anh Khoa (Cơ khí)", "S01 - Hết phôi / Chờ tiếp liệu"),
        (1, "line1", "ST02", "EMERGENCY", "MACHINE_FAIL", 1729003600.0, 1729003622.0, 1729003710.0, 22.0, 110.0, "COMPLETED", "2026-12-01 09:30:10", "2026-12-01 09:32:00", "Lê Ngọc Mai (Tự động hóa)", "M01 - Kẹt cơ khí / Gãy dao cụ"),
        (1, "line1", "ST03", "WARNING", "MATERIAL_LOW", 1729007200.0, 1729007212.0, 1729007250.0, 12.0, 50.0, "COMPLETED", "2026-12-01 10:45:00", "2026-12-01 10:45:50", "Huỳnh Tấn Phát (Bảo trì cơ điện)", "S01 - Hết phôi / Chờ tiếp liệu"),
        (2, "line1", "ST01", "EMERGENCY", "MACHINE_FAIL", 1729010800.0, 1729010818.0, 1729010895.0, 18.0, 95.0, "COMPLETED", "2026-12-01 11:20:15", "2026-12-01 11:21:50", "Đặng Anh Khoa (Cơ khí)", "M02 - Động cơ quá tải / Quá nhiệt"),
        (2, "line1", "ST02", "EMERGENCY", "MACHINE_FAIL", 1729014400.0, 1729014410.0, 1729014485.0, 10.0, 85.0, "COMPLETED", "2026-12-01 13:10:05", "2026-12-01 13:11:30", "Lê Ngọc Mai (Tự động hóa)", "E01 - Cảm biến quang bị bẩn / Sai vị trí"),
        (2, "line1", "ST03", "WARNING", "MATERIAL_LOW", 1729018000.0, 1729018014.0, 1729018060.0, 14.0, 60.0, "COMPLETED", "2026-12-01 14:00:00", "2026-12-01 14:01:00", "Huỳnh Tấn Phát (Bảo trì cơ điện)", "S01 - Hết phôi / Chờ tiếp liệu"),
    ]
    for inc in sample_incidents:
        cur.execute("""
            INSERT INTO incidents (
                incident_number, line_id, station_id, severity, issue_type,
                t_start, t_ack, t_resolve, mtta, downtime,
                status, created_at, updated_at, technician, reason_code
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
        """, inc)
    conn.commit()
    conn.close()
    print("✅ Đã nạp 6 bản ghi mẫu Đa trạm (đánh số riêng từng trạm)!")
    show_database()


def clear_database():
    confirm = input("⚠️ Bạn có chắc muốn xóa sạch toàn bộ bản ghi trong CSDL? (y/N): ")
    if confirm.lower() == 'y':
        conn = get_connection()
        conn.execute("DELETE FROM incidents;")
        conn.execute("DELETE FROM sqlite_sequence WHERE name='incidents';")
        conn.commit()
        conn.close()
        print("🗑️ Đã xóa sạch dữ liệu trong andon_history.db.")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        if sys.argv[1] == "--seed":
            seed_database()
        elif sys.argv[1] == "--clear":
            clear_database()
    else:
        show_database()
