"""
=============================================================================
  CÔNG CỤ KIỂM TRA & XEM CƠ SỞ DỮ LIỆU SQLITE ĐA TRẠM (SMART ANDON v3.0)
  File CSDL: andon_history.db (Hỗ trợ ST01, ST02, ST03)
=============================================================================
Hướng dẫn sử dụng:
  - Xem danh sách sự cố:      python view_db.py
  - Tạo 6 sự cố mẫu đa trạm:  python view_db.py --seed
  - Xóa trắng CSDL để test:   python view_db.py --clear
"""

import os
import sys
import sqlite3
from datetime import datetime, timezone, timedelta

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass

VN_TZ = timezone(timedelta(hours=7))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "andon_history.db")


def format_duration(seconds):
    if seconds is None:
        return "—"
    sec = round(float(seconds), 1)
    if sec < 60:
        return f"{sec}s"
    mins = int(sec // 60)
    rem = int(sec % 60)
    return f"{mins}m {rem}s"


def get_connection():
    return sqlite3.connect(DB_PATH)


def show_database():
    if not os.path.exists(DB_PATH):
        print(f"\n❌ Chưa tìm thấy file CSDL tại: {DB_PATH}")
        print("👉 Hãy khởi động 'python backend_andon.py' để tự động tạo CSDL.\n")
        return

    size_kb = os.path.getsize(DB_PATH) / 1024
    conn = get_connection()
    cur = conn.cursor()

    cur.execute("SELECT COUNT(*) FROM incidents;")
    total_count = cur.fetchone()[0]

    cur.execute("SELECT COUNT(*) FROM incidents WHERE status = 'COMPLETED';")
    completed_count = cur.fetchone()[0]

    cur.execute("""
        SELECT incident_number, station_id, created_at, severity, issue_type,
               technician, reason_code, mtta, downtime, status
        FROM incidents
        ORDER BY incident_number ASC;
    """)
    rows = cur.fetchall()

    print("\n" + "=" * 112)
    print("   📊 CƠ SỞ DỮ LIỆU SỰ CỐ ĐA TRẠM SMART ANDON (SQLITE: andon_history.db)")
    print(f"   Vị trí file : {DB_PATH} ({size_kb:.1f} KB)")
    print(f"   Tổng sự cố  : {total_count} bản ghi ({completed_count} đã hoàn tất)")
    print("=" * 112)

    if not rows:
        print("\n   ℹ️  Hiện tại chưa có sự cố nào được lưu trong CSDL.")
        print("   👉 Để tạo 6 bản ghi mẫu cho cả 3 trạm (ST01, ST02, ST03), hãy chạy:")
        print("      python view_db.py --seed\n")
        print("=" * 112 + "\n")
        conn.close()
        return

    header = f"{'#':<4} | {'Trạm':<5} | {'Thời điểm':<19} | {'Mức độ':<9} | {'Loại lỗi':<12} | {'KTV phụ trách':<20} | {'Mã nguyên nhân':<15} | {'MTTA':<6} | {'Downtime':<8} | {'Trạng thái':<10}"
    print(header)
    print("-" * 112)

    total_down = 0.0
    valid_mtta = []

    for r in rows:
        inc_num = f"#{r[0]}"
        station = r[1] or "ST01"
        created = r[2] or "—"
        sev = r[3] or "—"
        issue = r[4] or "—"
        tech = r[5] or "—"
        if len(tech) > 18:
            tech = tech[:17] + "…"
        reason = r[6] or "—"
        if len(reason) > 13:
            reason = reason[:12] + "…"
        mtta_str = format_duration(r[7])
        down_str = format_duration(r[8])
        status = r[9] or "—"

        if r[7] is not None:
            valid_mtta.append(float(r[7]))
        if r[8] is not None:
            total_down += float(r[8])

        print(f"{inc_num:<4} | {station:<5} | {created:<19} | {sev:<9} | {issue:<12} | {tech:<20} | {reason:<15} | {mtta_str:<6} | {down_str:<8} | {status:<10}")

    print("-" * 112)
    avg_mtta = sum(valid_mtta) / len(valid_mtta) if valid_mtta else 0.0
    avg_mttr = total_down / completed_count if completed_count > 0 else 0.0

    print(f"📈 TỔNG KẾT: Tổng Downtime: {format_duration(total_down)} | MTTA trung bình: {format_duration(avg_mtta)} | MTTR trung bình: {format_duration(avg_mttr)}")
    print("=" * 112 + "\n")
    conn.close()


def seed_database():
    conn = get_connection()
    cur = conn.cursor()

    sample_incidents = [
        (1, "ST01", "WARNING", "MATERIAL_LOW", 1729000000.0, 1729000015.0, 1729000045.0, 15.0, 45.0, "COMPLETED", "2026-11-23 08:15:20", "2026-11-23 08:16:05", "Đặng Anh Khoa (Cơ khí)", "S01 - Hết phôi / Chờ tiếp liệu"),
        (2, "ST02", "EMERGENCY", "MACHINE_FAIL", 1729003600.0, 1729003622.0, 1729003710.0, 22.0, 110.0, "COMPLETED", "2026-11-23 09:30:10", "2026-11-23 09:32:00", "Lê Ngọc Mai (Tự động hóa)", "M01 - Kẹt cơ khí / Gãy dao cụ"),
        (3, "ST03", "WARNING", "MATERIAL_LOW", 1729007200.0, 1729007212.0, 1729007250.0, 12.0, 50.0, "COMPLETED", "2026-11-23 10:45:00", "2026-11-23 10:45:50", "Huỳnh Tấn Phát (Bảo trì cơ điện)", "S01 - Hết phôi / Chờ tiếp liệu"),
        (4, "ST01", "EMERGENCY", "MACHINE_FAIL", 1729010800.0, 1729010818.0, 1729010895.0, 18.0, 95.0, "COMPLETED", "2026-11-23 11:20:15", "2026-11-23 11:21:50", "Đặng Anh Khoa (Cơ khí)", "M02 - Động cơ quá tải / Quá nhiệt"),
        (5, "ST02", "EMERGENCY", "MACHINE_FAIL", 1729014400.0, 1729014410.0, 1729014485.0, 10.0, 85.0, "COMPLETED", "2026-11-23 13:10:05", "2026-11-23 13:11:30", "Lê Ngọc Mai (Tự động hóa)", "E01 - Cảm biến quang bị bẩn / Sai vị trí"),
        (6, "ST03", "WARNING", "MATERIAL_LOW", 1729018000.0, 1729018014.0, 1729018060.0, 14.0, 60.0, "COMPLETED", "2026-11-23 14:00:00", "2026-11-23 14:01:00", "Huỳnh Tấn Phát (Bảo trì cơ điện)", "S01 - Hết phôi / Chờ tiếp liệu"),
    ]

    for inc in sample_incidents:
        cur.execute("""
            INSERT OR REPLACE INTO incidents (
                id, incident_number, station_id, severity, issue_type,
                t_start, t_ack, t_resolve, mtta, downtime,
                status, created_at, updated_at, technician, reason_code
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (inc[0], inc[0], inc[1], inc[2], inc[3], inc[4], inc[5], inc[6], inc[7], inc[8], inc[9], inc[10], inc[11], inc[12], inc[13]))

    conn.commit()
    conn.close()
    print("✅ Đã nạp thành công 6 bản ghi sự cố mẫu Đa trạm (ST01, ST02, ST03) vào andon_history.db!")
    show_database()


def clear_database():
    confirm = input("⚠️ Bạn có chắc muốn xóa sạch toàn bộ bản ghi trong CSDL? (y/N): ")
    if confirm.lower() == 'y':
        conn = get_connection()
        cur = conn.cursor()
        cur.execute("DELETE FROM incidents;")
        cur.execute("DELETE FROM sqlite_sequence WHERE name='incidents';")
        conn.commit()
        conn.close()
        print("🗑️ Đã xóa sạch dữ liệu trong andon_history.db.")
    else:
        print("Đã hủy thao tác.")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        if sys.argv[1] == "--seed":
            seed_database()
        elif sys.argv[1] == "--clear":
            clear_database()
        else:
            print("Tham số không hợp lệ. Sử dụng: python view_db.py [--seed | --clear]")
    else:
        show_database()
