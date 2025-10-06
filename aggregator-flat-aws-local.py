#+------------------+-------+-------------+-----------------------------+----------------------------------------+
#| Original         | Short | Data Type   | Example Value               | Notes                                  |
#+------------------+-------+-------------+-----------------------------+----------------------------------------+
#| schema_version   | V     | string      | "v1"                        | Usually static; consider dropping      |
#| location         | F0     | string     | "Factory_Floor"            | Often constant; can be inferred        |
#| machine_id       | M     | string      | "machine_10"               | Essential for grouping                 |
#| line_id          | Ln    | string      | "Line_1"                   | Useful for layout or zone analysis     |
#| temperature      | T     | float       | 22.78                      | Trim to 1–2 decimals                   |
#| current          | I     | float       | 0.5567067861557007         | Trim to 2 decimals                     |
#| vibration        | VB    | float       | 0.00660130986943841        | Trim to 4 decimals                     |
#| crc32            | X     | integer     | 1959254637                 | Optional; used for integrity checks    |
#| timestamp        | TS    | integer     | 1758838991                 | UNIX epoch; keep as-is                 |
#| rssi             | R     | integer     | -71                        | Useful for signal diagnostics          |
#+------------------+-------+-------------+-----------------------------+----------------------------------------+

import time, json, zlib
import paho.mqtt.client as mqtt
import ssl
from sim_lora import generate_payload
import struct
from influxdb_client import InfluxDBClient, Point, WritePrecision
import requests
import certifi

#INFLUX_URL = "https://eu-central-1-1.aws.cloud2.influxdata.com/api/v2/write"
#INFLUX_TOKEN = "CnjXXWPEQKdwRp01XIvMyiS1qzqesNwnB0Ug_a7TjCwd5zRuQ8_hG2f2fgtuP3RZRgMT6qk9qNoynzt1jR1Q1Q=="
#INFLUX_ORG = "prognostics"
#INFLUX_BUCKET = "inspection_data"

INFLUX_URL = "http://51.20.2.246:8086/api/v2/write"
INFLUX_TOKEN = "2-TLbcJERj9nypdEcnM9PLabpv8GYfwt7krrdktAV4jNSMvEBzwnC9maYSOsyrmFA3jmkuQLGshOelL2mVbgjg=="
INFLUX_ORG = "aetherhive"
INFLUX_BUCKET = "factory_1_bucket"

# AWS IoT Core endpoint
endpoint = "a2953n4qzjiumg-ats.iot.eu-north-1.amazonaws.com"

# MQTT topic
#topic = "aetherhive/aggregator/test"
topic_base = "aetherhive/aggregator/batch"

# Create client
client = mqtt.Client(protocol=mqtt.MQTTv5)


client.tls_set(
    ca_certs="AmazonRootCA1.pem",
    certfile="device.pem.crt",
    keyfile="private.pem.key",
    tls_version=ssl.PROTOCOL_TLSv1_2
)
client.tls_insecure_set(True)
client.connect(endpoint, port=8883, keepalive=60)
client.loop_start()


def push_to_influx(packet):
    # Use current time in seconds
    ts = int(time.time())
    #rssi = int(float(packet.get("R", 0)))  # handles float strings safely
    rssi = int(packet.get("R", 0) or 0)
    #rssi = 5
    # Build line protocol string
    line = (
        f"inspection,"
        f"machine_id={packet['M']},"
        f"line_id={packet['Ln']} "
        f"temperature={packet['T']},"
        f"current={packet['I']},"
        f"vibration={packet['VB']},"
        f"rssi={rssi}i {ts}"
    )
    #print("Line Protocol:", repr(line))
    try:
        response = requests.post(
            f"{INFLUX_URL}?org={INFLUX_ORG}&bucket={INFLUX_BUCKET}&precision=s",
            headers={
                "Authorization": f"Token {INFLUX_TOKEN}",
                "Content-Type": "text/plain; charset=utf-8"
            },
            data=line,
            verify=certifi.where()
        )
        response.raise_for_status()
        #print("✅ Data pushed to InfluxDB:", line)
        #print("Status Code:", response.status_code)
        #print("Response Text:", response.text)
    except requests.exceptions.HTTPError as e:
        print("❌ HTTP error:", e.response.text)
    except Exception as e:
        print("❌ General error:", str(e))








def flatten_packet(packet):
    return {
        "V": packet["V"],
        "F0": packet["F0"],
        "M": packet["M"],
        "Ln": packet["Ln"],
        "T": round(packet["T"], 2),
        "I": round(packet["I"], 6),
        "VB": round(packet["VB"], 6),
        "TS": packet["TS"],
        "X": packet.get("X"),
        "R": packet.get("R")
    }
    
def decode_lora_payload(payload_bytes, schema_version="v1"):
    if len(payload_bytes) < 12:
        raise ValueError("Payload too short: expected at least 12 bytes")

    # Decode core fields (big-endian)
    temp_raw = int.from_bytes(payload_bytes[0:2], 'big') / 100
    current = round((struct.unpack('>f', payload_bytes[2:6])[0]),6)
    vibration = round((struct.unpack('>f', payload_bytes[6:10])[0]),6)
    machine_id = f"machine_{payload_bytes[10]}"
    line_id = f"Line_{payload_bytes[11]}"

    # Optional extensions
    crc32 = None
    timestamp = None
    rssi = None

    if len(payload_bytes) >= 16:
        crc32 = int.from_bytes(payload_bytes[12:16], 'big')
    if len(payload_bytes) >= 20:
        timestamp = int.from_bytes(payload_bytes[16:20], 'big')
    if len(payload_bytes) >= 21:
        rssi = payload_bytes[20] - 256 if payload_bytes[20] > 127 else payload_bytes[20]  # signed RSSI

    return {
        "V": schema_version,
        "F0": "Factory_Floor",
        "M": machine_id,
        "Ln": line_id,
        "T": temp_raw,
        "I": current,
        "VB": vibration,
        "X": crc32,
        "TS": timestamp or int(time.time()),
        "R": rssi
    }



batch = []
while True:
    raw = generate_payload()
    decoded = decode_lora_payload(raw)
    batch.append(decoded)

    if len(batch) >= 4:  # package 4 machine data ad send to server as a batch
        flattened_batch = [flatten_packet(p) for p in batch]
        payload = {
            'timestamp': time.time(),
            'batch_id': f'batch_{int(time.time())}',
            'packets': flattened_batch,
        }
        payload['crc32'] = zlib.crc32(json.dumps(payload).encode())

        # MQTT publish
        topic = f"{topic_base}/{payload['batch_id']}"
        client.publish(topic, json.dumps(payload), qos=1)
        print(f"Published batch to {topic}")

        # Push each packet to InfluxDB
        for packet in flattened_batch:
            push_to_influx(packet)

        # Push batch to S3
        #push_to_s3(payload)

        batch = []

    time.sleep(2)



