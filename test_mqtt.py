import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion
import json
import time

BROKER = "broker.hivemq.com"
PORT = 1883
TOPIC_STATUS = "andon/factory/line1/station1/status"

# Khởi tạo client dùng chuẩn Callback API Version 2 của paho-mqtt
client = mqtt.Client(CallbackAPIVersion.VERSION2)

print("Đang kết nối tới HiveMQ Broker...")
client.connect(BROKER, PORT, 60)

# Bản tin mẫu đúng chuẩn JSON đã thống nhất
payload = {
    "station_id": "ST01",
    "status": "EMERGENCY",
    "issue_type": "MACHINE_FAIL",
    "timestamp": int(time.time())
}

# Gửi tin nhắn lên broker
client.publish(TOPIC_STATUS, json.dumps(payload))
print(f"-> Đã gửi thành công lên topic: {TOPIC_STATUS}")
print(f"-> Nội dung: {json.dumps(payload, indent=2)}")

# Đóng kết nối
client.disconnect()