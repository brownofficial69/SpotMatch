import hashlib
import hmac
import math
import os
import struct
import time

import h3

R_MAX_METERS = 500.0


def get_jittered_location(
    lat: float, lon: float, target_uuid: str
) -> tuple[float, float]:
    h3_cell = h3.latlng_to_cell(lat, lon, 8)
    center_lat, center_lon = h3.cell_to_latlng(h3_cell)
    epoch = int(time.time() // 3600)

    secret = os.getenv("SERVER_SECRET_KEY", "critical_production_secret").encode(
        "utf-8"
    )
    message = f"{target_uuid}:{epoch}".encode("utf-8")
    seed_hash = hmac.new(secret, message, hashlib.sha256).digest()

    val_x = struct.unpack("<I", seed_hash[0:4])[0] / 0xFFFFFFFF
    val_y = struct.unpack("<I", seed_hash[4:8])[0] / 0xFFFFFFFF

    dx = (val_x * 2.0 - 1.0) * R_MAX_METERS
    dy = (val_y * 2.0 - 1.0) * R_MAX_METERS

    lat_offset = dy / 111320.0
    lon_offset = dx / (111320.0 * math.cos(math.radians(center_lat)))

    return center_lat + lat_offset, center_lon + lon_offset


def calculate_bucketized_distance(
    lat1: float, lon1: float, lat2: float, lon2: float
) -> str:
    R = 6371000
    phi_1 = math.radians(lat1)
    phi_2 = math.radians(lat2)
    delta_phi = math.radians(lat2 - lat1)
    delta_lambda = math.radians(lon2 - lon1)

    a = (
        math.sin(delta_phi / 2.0) ** 2
        + math.cos(phi_1) * math.cos(phi_2) * math.sin(delta_lambda / 2.0) ** 2
    )
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    distance_meters = R * c

    if distance_meters < 1609:
        return "< 1_mile"
    elif distance_meters < 8046:
        return "1_to_5_miles"
    elif distance_meters < 16093:
        return "5_to_10_miles"
    return "> 10_miles"
