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
import struct
import random
import time
import zlib

def generate_payload(include_crc=True, include_timestamp=True, include_rssi=True):
    # Core fields
    temp = int(random.uniform(20.0, 80.0) * 100)  # uint16, scaled
    current = round(random.uniform(0.0, 1000.0), 6)
    #current = random.uniform(0.5, 5.0)            # float32
    vibration = round(random.uniform(0.001, 100.00), 6)       # float32
    machine_id = random.randint(1, 4)            # uint8  4 Machines
    line_id = random.randint(1, 5)                # uint8

    # Pack core payload (big-endian)
   # payload = struct.pack('>HffBB', temp, current, vibration, machine_id, line_id)
    payload = struct.pack('>HffBB', temp, current, vibration, machine_id, line_id)

    # Optional: CRC32 of core payload
    if include_crc:
        crc32 = zlib.crc32(payload)
        payload += crc32.to_bytes(4, 'big')

    # Optional: Timestamp
    if include_timestamp:
        timestamp = int(time.time())
        payload += timestamp.to_bytes(4, 'big')

    # Optional: RSSI (signed int8)
    if include_rssi:
        rssi = random.randint(-100, -30)
        payload += struct.pack('b', rssi)

    return payload