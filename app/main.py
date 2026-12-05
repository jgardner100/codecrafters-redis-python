#!/Users/johng/bin/python
#!/usr/bin/python

import socket
import threading
import time
import sys
import base64
import os
import struct
import math
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer


# Global dictionary to store key-value pairs
store = {}
# Dictionary to store expiry times (in absolute time)
expiry_times = {}
store_lock = threading.Lock()

# Dictionary to track blocked clients waiting for lists
# Format: {key: [(connection, event), ...]}
blocked_clients = {}
blocked_clients_lock = threading.Lock()

# Dictionary to track blocked clients waiting for streams (XREAD BLOCK)
# Format: {key: [(connection, event, context), ...]} where context includes stream_id_str
blocked_streams = {}
blocked_streams_lock = threading.Lock()

# Dictionary to track subscribers to channels
# Format: {channel_name: set(connection_ids)}
subscribers = {}
subscribers_lock = threading.Lock()

# Dictionary to map connection IDs to their sockets
# Format: {connection_id: socket}
connection_sockets = {}
connection_sockets_lock = threading.Lock()

# Dictionary to track per-client subscribed channels
# Format: {connection_id: set of channel names}
client_subscriptions = {}
client_subscriptions_lock = threading.Lock()

# Dictionary to track per-client subscribed mode state
# Format: {connection_id: bool}
client_subscription_modes = {}
client_subscription_modes_lock = threading.Lock()

# Dictionary to track transaction state per connection
# Format: {connection_id: {"in_transaction": bool, "queued_commands": [...]}}
transaction_states = {}
transaction_states_lock = threading.Lock()

# Dictionary to track watched keys per connection
# Format: {connection_id: set of watched keys}
watched_keys = {}
watched_keys_lock = threading.Lock()

# Dictionary to track dirty flags for watched keys
# Format: {connection_id: set of dirty keys}
dirty_watched_keys = {}
dirty_watched_keys_lock = threading.Lock()

# Dictionary to track authenticated user per connection
# Format: {connection_id: username}
authenticated_users = {}
authenticated_users_lock = threading.Lock()

# Dictionary to track whether a connection is authenticated
# Format: {connection_id: bool}
authenticated_connections = {}
authenticated_connections_lock = threading.Lock()

# Dictionary to track users
acl_users_lock = threading.Lock()
acl_users = {
    "default": {
        "flags": {"nopass"},
        "passwords": set(),  # SHA-256 hex digests if AUTH / ACL SETUSER is added later
        "keys": set(),
        "commands": set(),
    }
}

# Metrics tracking
start_time = time.time()
active_connections = 0
connections_lock = threading.Lock()

# Replication configuration
server_role = "master"  # Default role
replicaof_config = None  # Will store (host, port) if this server is a replica
master_replid = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"  # Hardcoded replication ID
master_repl_offset = 0  # Replication offset starts at 0

# Replica offset tracking - tracks bytes of commands processed by this replica
replica_offset = 0
replica_offset_lock = threading.Lock()

# Replica listening port (to be set when --port is parsed)
replica_port = 6379

# Dictionary to track replica connections (only used by master)
# Format: {replica_id: socket}
replicas = {}
replicas_lock = threading.Lock()

# Track replica acknowledgments for WAIT command
# Format: {replica_id: acknowledged_offset}
replica_acks = {}
replica_acks_lock = threading.Lock()

# Track last write offset on master (for WAIT with propagated commands)
last_write_offset = 0
last_write_offset_lock = threading.Lock()

# RDB persistence configuration
rdb_dir = ""  # Directory where RDB file is stored
rdb_dbfilename = ""  # Name of the RDB file

# AOF persistence configuration
aof_dir = ""  # Directory where AOF files are stored (defaults to current working directory)
appendonly = "no"  # AOF is disabled by default
appenddirname = "appendonlydir"  # Subdirectory for AOF files
appendfilename = "appendonly.aof"  # Name of the AOF file
appendfsync = "everysec"  # How often to flush AOF to disk

# AOF file handle (for writing commands)
aof_file_handle = None
aof_file_lock = threading.Lock()

# Constants for GEOADD validation
GEOADD_LONGITUDE_MIN = -180.0
GEOADD_LONGITUDE_MAX = 180.0
GEOADD_LATITUDE_MIN = -85.05112878
GEOADD_LATITUDE_MAX = 85.05112878

# Geohashing constants
# WGS84 bounds
GEO_LAT_MIN = -85.05112878
GEO_LAT_MAX = 85.05112878
GEO_LONG_MIN = -180.0
GEO_LONG_MAX = 180.0

# Earth's radius in meters (exact value used by Redis)
EARTH_RADIUS_M = 6372797.560856

def encode_acl_user(user_info):
  flags = sorted(user_info.get("flags", set()))
  passwords = sorted(user_info.get("passwords", set()))

  response = b"*4\r\n"
  response += encode_bulk_string("flags")
  response += encode_array(flags)
  response += encode_bulk_string("passwords")
  response += encode_array(passwords)
  return response

# Empty RDB file (binary representation)
# This is a valid minimal RDB file with REDIS header, version 9, and EOF marker
# Format: "REDIS" + "0009" + 0xFF (EOF marker) + 8-byte checksum (all zeros for now)
def get_empty_rdb_binary():
    """
    Get the binary content of an empty RDB file.
    
    A valid RDB file structure:
    - Bytes 0-4: Magic string "REDIS"
    - Bytes 5-8: Version number "0009"
    - Bytes 9+: Database content (empty in this case)
    - Last byte: 0xFF (EOF marker)
    - Last 8 bytes: CRC64 checksum (8 bytes)
    
    Returns the binary content that can be sent to the replica.
    """
    rdb = bytearray()
    rdb.extend(b'REDIS')
    rdb.extend(b'0009')
    rdb.append(0xFF)
    rdb.extend(bytes(8))
    return bytes(rdb)


def encode_rdb_file_response(rdb_binary):
    """
    Encode an RDB file response in RESP format.
    
    Format: $<length>\r\n<binary_contents>
    """
    response = f"${len(rdb_binary)}\r\n".encode('utf-8')
    response += rdb_binary
    return response


def parse_resp(data):
    """
    Parse RESP protocol data and return a list of strings.
    Handles RESP Arrays.
    """
    data_str = data.decode('utf-8', errors='ignore')
    lines = data_str.split('\r\n')
    
    result = []
    i = 0
    
    while i < len(lines):
        line = lines[i]
        
        if not line:
            i += 1
            continue
        
        if line.startswith('*'):
            array_length = int(line[1:])
            i += 1
            for _ in range(array_length):
                while i < len(lines) and not lines[i]:
                    i += 1
                
                if i < len(lines) and lines[i].startswith('$'):
                    bulk_length = int(lines[i][1:])
                    i += 1
                    while i < len(lines) and not lines[i]:
                        i += 1
                    if i < len(lines):
                        result.append(lines[i])
                        i += 1
                elif i < len(lines) and lines[i].startswith('+'):
                    result.append(lines[i][1:])
                    i += 1
        elif line.startswith('$'):
            bulk_length = int(line[1:])
            i += 1
            if i < len(lines):
                result.append(lines[i])
                i += 1
        elif line.startswith('+'):
            result.append(lines[i][1:])
            i += 1
        else:
            i += 1
    
    return result


def parse_multiple_resp_arrays(data):
    """
    Parse multiple RESP arrays from a single data chunk.
    """
    commands = []
    data_str = data.decode('utf-8', errors='ignore')
    lines = data_str.split('\r\n')
    
    i = 0
    while i < len(lines):
        line = lines[i]
        
        if not line:
            i += 1
            continue
        
        if line.startswith('*'):
            array_length = int(line[1:])
            i += 1
            
            command = []
            for _ in range(array_length):
                while i < len(lines) and not lines[i]:
                    i += 1
                
                if i < len(lines) and lines[i].startswith('$'):
                    bulk_length = int(lines[i][1:])
                    i += 1
                    while i < len(lines) and not lines[i]:
                        i += 1
                    if i < len(lines):
                        command.append(lines[i])
                        i += 1
                elif i < len(lines) and lines[i].startswith('+'):
                    command.append(lines[i][1:])
                    i += 1
            
            if command:
                commands.append(command)
        else:
            i += 1
    
    return commands


def encode_bulk_string(s):
    """Encode a string as a RESP bulk string."""
    if isinstance(s, str):
        s_bytes = s.encode('utf-8')
    elif isinstance(s, bytes):
        s_bytes = s
    else:
        s_bytes = str(s).encode('utf-8')
    
    return f"${len(s_bytes)}\r\n{s_bytes.decode('utf-8')}\r\n".encode('utf-8')


def encode_null_bulk_string():
    """Encode a null bulk string as per RESP protocol."""
    return b"$-1\r\n"


def encode_null_array():
    """Encode a null array as per RESP protocol."""
    return b"*-1\r\n"


def encode_integer(num):
    """Encode an integer as a RESP integer."""
    return f":{num}\r\n".encode('utf-8')


def encode_simple_string(s):
    """Encode a string as a RESP simple string."""
    return f"+{s}\r\n".encode('utf-8')


def encode_array(elements):
    """Encode a list of strings as a RESP array."""
    if not elements:
        return b"*0\r\n"
    
    response = f"*{len(elements)}\r\n".encode('utf-8')
    for element in elements:
        response += encode_bulk_string(element)
    
    return response


def encode_nested_array(nested_elements):
    """
    Encode a nested array (array of arrays) as a RESP array.
    """
    if not nested_elements:
        return b"*0\r\n"
    
    response = b""
    response += f"*{len(nested_elements)}\r\n".encode('utf-8')
    
    for element_list in nested_elements:
        if isinstance(element_list, list):
            response += b"*2\r\n"
            response += encode_bulk_string(element_list[0])
            kv_array = element_list[1]
            response += f"*{len(kv_array)}\r\n".encode('utf-8')
            for kv_item in kv_array:
                response += encode_bulk_string(kv_item)
        else:
            response += encode_bulk_string(str(element_list))
    
    return response


def encode_streams_response(streams_data):
    """
    Encode a streams response for XREAD.
    """
    if not streams_data:
        return encode_null_array()
    
    response = b""
    response += f"*{len(streams_data)}\r\n".encode('utf-8')
    
    for stream_key, entries in streams_data:
        response += b"*2\r\n"
        response += encode_bulk_string(stream_key)
        response += f"*{len(entries)}\r\n".encode('utf-8')
        for entry_id, kv_list in entries:
            response += b"*2\r\n"
            response += encode_bulk_string(entry_id)
            response += f"*{len(kv_list)}\r\n".encode('utf-8')
            for kv_item in kv_list:
                response += encode_bulk_string(kv_item)
    
    return response


def encode_error(error_message):
    """Encode an error message as a RESP simple error."""
    return f"-{error_message}\r\n".encode('utf-8')


def encode_response(response_obj):
    """
    Encode various response types into RESP format.
    """
    if isinstance(response_obj, bytes):
        return response_obj
    elif isinstance(response_obj, tuple):
        resp_type, data = response_obj
        if resp_type == 'simple':
            return encode_simple_string(data)
        elif resp_type == 'integer':
            return encode_integer(data)
        elif resp_type == 'bulk':
            if data is None:
                return encode_null_bulk_string()
            else:
                return encode_bulk_string(data)
        elif resp_type == 'array':
            if data is None:
                return encode_null_array()
            else:
                return encode_array(data)
        elif resp_type == 'error':
            return encode_error(data)
        elif resp_type == 'null':
            return encode_null_bulk_string()
    elif isinstance(response_obj, str):
        return encode_bulk_string(response_obj)
    elif isinstance(response_obj, int):
        return encode_integer(response_obj)
    
    return encode_bulk_string(str(response_obj))


def mark_key_dirty(key):
    """Mark all connections that are watching this key as having a dirty watch."""
    with dirty_watched_keys_lock:
        with watched_keys_lock:
            for conn_id, watched in watched_keys.items():
                if key in watched:
                    dirty_watched_keys.setdefault(conn_id, set()).add(key)


def is_write_command(command):
    """
    Determine if a command is a write command that should be logged to AOF and propagated to replicas.
    """
    write_commands = {
        "SET", "INCR", "DECR", "DEL", "APPEND", "INCRBYFLOAT",
        "RPUSH", "LPUSH", "RPOP", "LPOP", "LSET", "LTRIM",
        "SADD", "SREM", "SPOP",
        "HSET", "HDEL", "HINCRBY", "HINCRBYFLOAT",
        "ZADD", "ZREM", "ZINCRBY",
        "XADD", "XDEL", "XTRIM",
        "FLUSHDB", "FLUSHALL", "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT", "PERSIST",
        "SETBIT", "BITOP", "GEOADD"
    }
    return command in write_commands


def get_active_aof_filename():
    """
    Read the manifest file and return the name of the active incremental AOF file.
    """
    global aof_dir, appenddirname, appendfilename
    
    if aof_dir:
        full_aof_path = os.path.join(aof_dir, appenddirname)
    else:
        full_aof_path = os.path.join(os.getcwd(), appenddirname)
    
    manifest_file_path = os.path.join(full_aof_path, f"{appendfilename}.manifest")
    
    try:
        with open(manifest_file_path, 'r') as f:
            for line in f:
                parts = line.strip().split()
                if len(parts) >= 6 and parts[0] == "file" and parts[4] == "type":
                    file_type = parts[5]
                    if file_type == "i":
                        filename = parts[1]
                        return filename
    except Exception as e:
        print(f"Error reading AOF manifest file: {e}")
    
    return None


def open_aof_file():
    """
    Open the active AOF file for appending.
    """
    global aof_dir, appenddirname, appendfilename, aof_file_handle
    
    aof_filename = get_active_aof_filename()
    if aof_filename is None:
        print("Error: No active AOF file found in manifest")
        return None
    
    if aof_dir:
        full_aof_path = os.path.join(aof_dir, appenddirname)
    else:
        full_aof_path = os.path.join(os.getcwd(), appenddirname)
    
    aof_file_path = os.path.join(full_aof_path, aof_filename)
    
    try:
        file_handle = open(aof_file_path, 'ab')
        print(f"Opened AOF file for writing: {aof_file_path}")
        return file_handle
    except Exception as e:
        print(f"Error opening AOF file {aof_file_path}: {e}")
        return None


def append_command_to_aof(command_parts):
    """
    Append a write command to the AOF file in RESP format.
    """
    global aof_file_handle, appendonly, appendfsync, aof_file_lock
    
    if appendonly.lower() != "yes":
        return True
    
    if not command_parts:
        return True
    
    command = command_parts[0].upper()
    if not is_write_command(command):
        print(f"Skipping AOF append for non-modifying command: {command}")
        return True
    
    try:
        with aof_file_lock:
            if aof_file_handle is None:
                aof_file_handle = open_aof_file()
                if aof_file_handle is None:
                    return False
            
            command_encoded = encode_array(command_parts)
            aof_file_handle.write(command_encoded)
            
            if appendfsync.lower() == "always":
                aof_file_handle.flush()
                os.fsync(aof_file_handle.fileno())
                print(f"Appended and flushed write command to AOF: {command_parts[0]}")
            else:
                print(f"Appended write command to AOF: {command_parts[0]}")
            
            return True
    except Exception as e:
        print(f"Error appending command to AOF: {e}")
        return False


def replay_aof_file():
    """
    Replay commands from the AOF file to restore the database state on startup.
    """
    global appendonly, aof_dir, appenddirname, appendfilename
    
    if appendonly.lower() != "yes":
        print("AOF persistence is disabled, skipping AOF replay")
        return 0
    
    aof_filename = get_active_aof_filename()
    if aof_filename is None:
        print("No active AOF file found in manifest, skipping replay")
        return 0
    
    if aof_dir:
        full_aof_path = os.path.join(aof_dir, appenddirname)
    else:
        full_aof_path = os.path.join(os.getcwd(), appenddirname)
    
    aof_file_path = os.path.join(full_aof_path, aof_filename)
    
    if not os.path.exists(aof_file_path):
        print(f"AOF file not found: {aof_file_path}")
        return 0
    
    try:
        with open(aof_file_path, 'rb') as f:
            aof_data = f.read()
    except Exception as e:
        print(f"Error reading AOF file {aof_file_path}: {e}")
        return 0
    
    if not aof_data:
        print(f"AOF file is empty: {aof_file_path}")
        return 0
    
    commands_replayed = 0
    
    try:
        commands = parse_multiple_resp_arrays(aof_data)
        print(f"Found {len(commands)} commands in AOF file")
        
        for idx, command_parts in enumerate(commands):
            if not command_parts:
                continue
            
            command_name = command_parts[0].upper()
            print(f"Replaying command {idx + 1}: {command_name} {' '.join(command_parts[1:])}")
            execute_command(command_parts, is_propagated=True)
            commands_replayed += 1
        
        print(f"Successfully replayed {commands_replayed} commands from AOF file")
        return commands_replayed
    
    except Exception as e:
        print(f"Error replaying AOF file: {e}")
        import traceback
        traceback.print_exc()
        return 0


def propagate_command_to_replicas(command_parts):
    """
    Propagate a write command to all connected replicas.
    """
    global last_write_offset
    
    command_encoded = encode_array(command_parts)
    
    with replicas_lock:
        replica_list = list(replicas.items())
    
    disconnected_replicas = []
    for replica_id, replica_socket in replica_list:
        try:
            replica_socket.sendall(command_encoded)
            print(f"Propagated command {command_parts[0]} to replica {replica_id}")
        except (socket.error, BrokenPipeError) as e:
            print(f"Failed to send command to replica {replica_id}: {e}")
            disconnected_replicas.append(replica_id)
    
    if disconnected_replicas:
        with replicas_lock:
            for replica_id in disconnected_replicas:
                if replica_id in replicas:
                    try:
                        replicas[replica_id].close()
                    except:
                        pass
                    del replicas[replica_id]
                    print(f"Removed replica {replica_id} due to connection error")
    
    with last_write_offset_lock:
        last_write_offset += len(command_encoded)
        print(f"Updated last_write_offset to {last_write_offset}")


def send_replconf_getack_to_replicas():
    """
    Send REPLCONF GETACK * to all connected replicas to get their current offsets.
    """
    getack_command = encode_array(["REPLCONF", "GETACK", "*"])
    
    with replicas_lock:
        replica_list = list(replicas.items())
    
    disconnected_replicas = []
    for replica_id, replica_socket in replica_list:
        try:
            replica_socket.sendall(getack_command)
            print(f"Sent REPLCONF GETACK * to replica {replica_id}")
        except (socket.error, BrokenPipeError) as e:
            print(f"Failed to send REPLCONF GETACK to replica {replica_id}: {e}")
            disconnected_replicas.append(replica_id)
    
    if disconnected_replicas:
        with replicas_lock:
            for replica_id in disconnected_replicas:
                if replica_id in replicas:
                    try:
                        replicas[replica_id].close()
                    except:
                        pass
                    del replicas[replica_id]
                    print(f"Removed replica {replica_id} due to connection error")


def deliver_message_to_subscribers(channel_name, message_contents):
    """
    Deliver a published message to all subscribed clients.
    """
    message_response = b"*3\r\n"
    message_response += b"$7\r\nmessage\r\n"
    message_response += encode_bulk_string(channel_name)
    message_response += encode_bulk_string(message_contents)
    
    with subscribers_lock:
        if channel_name not in subscribers:
            return
        subscriber_list = list(subscribers[channel_name])
    
    with connection_sockets_lock:
        for conn_id in subscriber_list:
            if conn_id in connection_sockets:
                try:
                    conn_socket = connection_sockets[conn_id]
                    conn_socket.sendall(message_response)
                    print(f"Delivered message to subscriber {conn_id} on channel {channel_name}")
                except (socket.error, BrokenPipeError) as e:
                    print(f"Failed to deliver message to subscriber {conn_id}: {e}")


# ============================================================================
# GEOHASHING FUNCTIONS
# ============================================================================

GEO_STEP = 26
GEO_LAT_MIN = -85.05112878
GEO_LAT_MAX = 85.05112878
GEO_LONG_MIN = -180.0
GEO_LONG_MAX = 180.0


def _quantize_to_26_bits(value, min_val, max_val):
    normalized = (value - min_val) / (max_val - min_val)
    normalized = max(0.0, min(normalized, 1.0 - 1e-12))
    return int(normalized * (1 << GEO_STEP))


def interleave_bits(lat_bits, lon_bits, bit_precision=GEO_STEP):
    """Interleave lon and lat bits into a (2 * bit_precision)-bit integer."""
    hash_code = 0
    for i in range(bit_precision - 1, -1, -1):
        lon_bit = (lon_bits >> i) & 1
        lat_bit = (lat_bits >> i) & 1
        hash_code = (hash_code << 1) | lon_bit
        hash_code = (hash_code << 1) | lat_bit
    return float(hash_code)


def latitude_to_bits(latitude):
    return _quantize_to_26_bits(latitude, GEO_LAT_MIN, GEO_LAT_MAX)


def longitude_to_bits(longitude):
    return _quantize_to_26_bits(longitude, GEO_LONG_MIN, GEO_LONG_MAX)


def geohash_encode(latitude, longitude):
    """Encode latitude and longitude into Redis's 52-bit geohash score."""
    lat_bits = latitude_to_bits(latitude)
    lon_bits = longitude_to_bits(longitude)
    return interleave_bits(lat_bits, lon_bits, GEO_STEP)


def geohash_decode(score):
    """
    Decode a 52-bit geohash score back to latitude and longitude (cell center).
    """
    hash_code = int(score)

    lat_bits = 0
    lon_bits = 0

    for i in range(GEO_STEP - 1, -1, -1):
        lon_bit = (hash_code >> (2 * i + 1)) & 1
        lon_bits = (lon_bits << 1) | lon_bit

        lat_bit = (hash_code >> (2 * i)) & 1
        lat_bits = (lat_bits << 1) | lat_bit

    lat_normalized = (lat_bits + 0.5) / float(1 << GEO_STEP)
    lon_normalized = (lon_bits + 0.5) / float(1 << GEO_STEP)

    latitude = GEO_LAT_MIN + lat_normalized * (GEO_LAT_MAX - GEO_LAT_MIN)
    longitude = GEO_LONG_MIN + lon_normalized * (GEO_LONG_MAX - GEO_LONG_MIN)

    return latitude, longitude


def haversine_distance(lat1, lon1, lat2, lon2):
    """
    Calculate the great circle distance between two points on Earth using the Haversine formula.
    """
    lat1_rad = math.radians(lat1)
    lon1_rad = math.radians(lon1)
    lat2_rad = math.radians(lat2)
    lon2_rad = math.radians(lon2)
    
    dlat = lat2_rad - lat1_rad
    dlon = lon2_rad - lon1_rad
    
    a = math.sin(dlat / 2.0) ** 2 + math.cos(lat1_rad) * math.cos(lat2_rad) * math.sin(dlon / 2.0) ** 2
    c = 2.0 * math.asin(math.sqrt(a))
    
    return EARTH_RADIUS_M * c


def convert_distance_unit(distance_meters, unit):
    """
    Convert distance from meters to the specified unit.
    """
    if unit == "m":
        return distance_meters
    elif unit == "km":
        return distance_meters / 1000.0
    elif unit == "ft":
        return distance_meters * 3.28084
    elif unit == "mi":
        return distance_meters / 1609.34
    else:
        return distance_meters


# ============================================================================
# RDB FILE PARSING FUNCTIONS
# ============================================================================

def parse_rdb_length_encoding(data, offset):
    """
    Parse a length-encoded value from RDB file data.
    """
    if offset >= len(data):
        return None, offset, None
    
    first_byte = data[offset]
    high_bits = (first_byte & 0xC0) >> 6
    low_6_bits = first_byte & 0x3F
    
    if high_bits == 0:
        return low_6_bits, offset + 1, None
    elif high_bits == 1:
        if offset + 1 >= len(data):
            return None, offset, None
        second_byte = data[offset + 1]
        length = ((low_6_bits << 8) | second_byte)
        return length, offset + 2, None
    elif high_bits == 2:
        if offset + 4 >= len(data):
            return None, offset, None
        length = struct.unpack('>I', data[offset + 1:offset + 5])[0]
        return length, offset + 5, None
    elif high_bits == 3:
        encoding_type = low_6_bits
        if encoding_type == 0:
            return "int8", offset + 1, "int8"
        elif encoding_type == 1:
            return "int16", offset + 1, "int16"
        elif encoding_type == 2:
            return "int32", offset + 1, "int32"
        elif encoding_type == 3:
            return "compressed", offset + 1, "compressed"
        else:
            return None, offset, None


def parse_rdb_string(data, offset):
    """
    Parse a string from RDB file data.
    """
    length, new_offset, encoding_type = parse_rdb_length_encoding(data, offset)
    
    if length is None:
        return None, offset
    
    if encoding_type == "int8":
        if new_offset >= len(data):
            return None, offset
        int_value = data[new_offset]
        return str(int_value), new_offset + 1
    elif encoding_type == "int16":
        if new_offset + 1 >= len(data):
            return None, offset
        int_value = struct.unpack('<H', data[new_offset:new_offset + 2])[0]
        return str(int_value), new_offset + 2
    elif encoding_type == "int32":
        if new_offset + 3 >= len(data):
            return None, offset
        int_value = struct.unpack('<I', data[new_offset:new_offset + 4])[0]
        return str(int_value), new_offset + 4
    elif encoding_type == "compressed":
        return None, offset
    elif isinstance(length, int):
        if new_offset + length > len(data):
            return None, offset
        string_value = data[new_offset:new_offset + length].decode('utf-8', errors='replace')
        return string_value, new_offset + length
    
    return None, offset


def load_rdb_file(file_path):
    """
    Load an RDB file and populate the store with key-value pairs.
    """
    global store, expiry_times
    
    if not os.path.exists(file_path):
        print(f"RDB file not found: {file_path}")
        return False
    
    try:
        with open(file_path, 'rb') as f:
            data = f.read()
        
        offset = 0
        
        if len(data) < 9:
            print("RDB file too short")
            return False
        
        header = data[0:5].decode('utf-8', errors='ignore')
        version = data[5:9].decode('utf-8', errors='ignore')
        
        if header != "REDIS":
            print(f"Invalid RDB header: {header}")
            return False
        
        print(f"RDB version: {version}")
        offset = 9
        
        while offset < len(data):
            byte = data[offset]
            
            if byte == 0xFA:
                offset += 1
                meta_key, offset = parse_rdb_string(data, offset)
                if meta_key is None:
                    break
                meta_value, offset = parse_rdb_string(data, offset)
                if meta_value is None:
                    break
                print(f"Metadata: {meta_key} = {meta_value}")
            
            elif byte == 0xFE:
                offset += 1
                db_index, offset, _ = parse_rdb_length_encoding(data, offset)
                if db_index is None:
                    break
                print(f"Database index: {db_index}")
                
                if offset < len(data) and data[offset] == 0xFB:
                    offset += 1
                    hash_table_size, offset, _ = parse_rdb_length_encoding(data, offset)
                    if hash_table_size is None:
                        break
                    expires_size, offset, _ = parse_rdb_length_encoding(data, offset)
                    if expires_size is None:
                        break
                    print(f"Hash table size: {hash_table_size}, Expires size: {expires_size}")
                
                while offset < len(data):
                    byte = data[offset]
                    
                    if byte == 0xFF:
                        print("Reached end of file marker")
                        return True
                    
                    elif byte == 0xFC:
                        offset += 1
                        if offset + 7 >= len(data):
                            break
                        expire_ms = struct.unpack('<Q', data[offset:offset + 8])[0]
                        offset += 8
                        
                        if offset >= len(data):
                            break
                        value_type = data[offset]
                        offset += 1
                        
                        key, offset = parse_rdb_string(data, offset)
                        if key is None:
                            break
                        
                        if value_type == 0:
                            value, offset = parse_rdb_string(data, offset)
                            if value is None:
                                break
                            
                            with store_lock:
                                store[key] = value
                                expiry_times[key] = expire_ms
                            
                            print(f"Loaded key '{key}' with value '{value}' (expires in {expire_ms}ms)")
                        else:
                            break
                    
                    elif byte == 0xFD:
                        offset += 1
                        if offset + 3 >= len(data):
                            break
                        expire_sec = struct.unpack('<I', data[offset:offset + 4])[0]
                        offset += 4
                        expire_ms = expire_sec * 1000
                        
                        if offset >= len(data):
                            break
                        value_type = data[offset]
                        offset += 1
                        
                        key, offset = parse_rdb_string(data, offset)
                        if key is None:
                            break
                        
                        if value_type == 0:
                            value, offset = parse_rdb_string(data, offset)
                            if value is None:
                                break
                            
                            with store_lock:
                                store[key] = value
                                expiry_times[key] = expire_ms
                            
                            print(f"Loaded key '{key}' with value '{value}' (expires in {expire_sec}s)")
                        else:
                            break
                    
                    elif byte == 0xFA or byte == 0xFE or byte == 0xFF:
                        break
                    
                    else:
                        value_type = byte
                        offset += 1
                        
                        key, offset = parse_rdb_string(data, offset)
                        if key is None:
                            break
                        
                        if value_type == 0:
                            value, offset = parse_rdb_string(data, offset)
                            if value is None:
                                break
                            
                            with store_lock:
                                store[key] = value
                                expiry_times.pop(key, None)
                            
                            print(f"Loaded key '{key}' with value '{value}'")
                        else:
                            break
            
            elif byte == 0xFF:
                print("Reached end of file marker")
                return True
            
            else:
                offset += 1
        
        return True
    
    except Exception as e:
        print(f"Error loading RDB file: {e}")
        return False


def validate_geoadd_coordinates(longitude, latitude):
    """
    Validate longitude and latitude values for GEOADD command.
    """
    if longitude < GEOADD_LONGITUDE_MIN or longitude > GEOADD_LONGITUDE_MAX:
        return False, "longitude"
    
    if latitude < GEOADD_LATITUDE_MIN or latitude > GEOADD_LATITUDE_MAX:
        return False, "latitude"
    
    return True, None


def execute_command(command_parts, is_propagated=False, conn_id=None):
    """
    Execute a single command and return the response as a bytes object (raw RESP).
    """
    global server_role, last_write_offset
    
    if not command_parts:
        return encode_error("ERR empty command")
    
    command = command_parts[0].upper()
    
    if server_role == "master" and is_write_command(command) and not is_propagated:
        propagate_command_to_replicas(command_parts)
        append_command_to_aof(command_parts)
 
    if command != "AUTH" and conn_id is not None:
      with authenticated_connections_lock:
        is_authed = authenticated_connections.get(conn_id, False)
      if not is_authed:
        return encode_error("NOAUTH Authentication required.")
   
    if command == "PING":
        return b"+PONG\r\n"
    elif command == "ECHO":
        if len(command_parts) > 1:
            return encode_bulk_string(command_parts[1])
        else:
            return b"-ERR wrong number of arguments for 'echo' command\r\n"
    elif command == "SUBSCRIBE":
        if len(command_parts) < 2:
            return encode_error("ERR wrong number of arguments for 'subscribe' command")
        
        channels = command_parts[1:]
        responses = []
        for channel in channels:
            response = b"*3\r\n"
            response += b"$9\r\nsubscribe\r\n"
            response += encode_bulk_string(channel)
            responses.append(response)
        
        combined_response = b""
        for i, response in enumerate(responses):
            combined_response += response
            combined_response += encode_integer(i + 1)
        
        return combined_response
    elif command == "UNSUBSCRIBE":
        return b""
    elif command == "PUBLISH":
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'publish' command")
        
        channel_name = command_parts[1]
        message_contents = command_parts[2]
        
        with subscribers_lock:
            if channel_name in subscribers:
                subscriber_count = len(subscribers[channel_name])
            else:
                subscriber_count = 0
        
        deliver_message_to_subscribers(channel_name, message_contents)
        return encode_integer(subscriber_count)
    elif command == "KEYS":
        if len(command_parts) < 2:
            return encode_error("ERR wrong number of arguments for 'keys' command")
        
        pattern = command_parts[1]
        
        if pattern == "*":
            with store_lock:
                all_keys = list(store.keys())
                valid_keys = [key for key in all_keys if not is_key_expired(key)]
            return encode_array(valid_keys)
        else:
            return encode_array([])
    elif command == "CONFIG":
        if len(command_parts) < 2:
            return encode_error("ERR wrong number of arguments for 'config' command")
        
        subcommand = command_parts[1].upper()
        
        if subcommand == "GET":
            if len(command_parts) < 3:
                return encode_error("ERR wrong number of arguments for 'config|get' command")
            
            param_name = command_parts[2].lower()
            
            if param_name == "dir":
                return encode_array(["dir", rdb_dir if rdb_dir else os.getcwd()])
            elif param_name == "dbfilename":
                return encode_array(["dbfilename", rdb_dbfilename])
            elif param_name == "appendonly":
                return encode_array(["appendonly", appendonly])
            elif param_name == "appenddirname":
                return encode_array(["appenddirname", appenddirname])
            elif param_name == "appendfilename":
                return encode_array(["appendfilename", appendfilename])
            elif param_name == "appendfsync":
                return encode_array(["appendfsync", appendfsync])
            else:
                return encode_array([])
        else:
            return encode_error("ERR Unknown subcommand or wrong number of arguments for 'config' command")
    elif command == "WAIT":
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'wait' command")
        
        try:
            numreplicas = int(command_parts[1])
            timeout = int(command_parts[2])
        except ValueError:
            return encode_error("ERR value is not an integer or out of range")
        
        with replicas_lock:
            current_replicas_count = len(replicas)
        
        if current_replicas_count == 0:
            return encode_integer(0)
        
        with last_write_offset_lock:
            has_pending_writes = last_write_offset > 0
        
        if not has_pending_writes:
            return encode_integer(current_replicas_count)
        
        send_replconf_getack_to_replicas()
        
        start_time = time.time()
        timeout_seconds = timeout / 1000.0
        
        while True:
            with replica_acks_lock:
                with last_write_offset_lock:
                    acked_replicas = sum(1 for offset in replica_acks.values() 
                                       if offset >= last_write_offset)
            
            if acked_replicas >= numreplicas:
                return encode_integer(acked_replicas)
            
            elapsed_time = time.time() - start_time
            if elapsed_time >= timeout_seconds:
                with replica_acks_lock:
                    with last_write_offset_lock:
                        acked_replicas = sum(1 for offset in replica_acks.values() 
                                           if offset >= last_write_offset)
                return encode_integer(acked_replicas)
            
            time.sleep(0.001)
    elif command == "REPLCONF":
        if len(command_parts) >= 3 and command_parts[1].upper() == "GETACK":
            with replica_offset_lock:
                current_offset = replica_offset
            return encode_array(["REPLCONF", "ACK", str(current_offset)])
        elif len(command_parts) >= 3 and command_parts[1].upper() == "ACK":
            try:
                replica_offset_value = int(command_parts[2])
                print(f"Received REPLCONF ACK with offset {replica_offset_value}")
            except (ValueError, IndexError):
                pass
            return b""
        else:
            return b"+OK\r\n"
    elif command == "PSYNC":
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'psync' command")
        
        response = f"+FULLRESYNC {master_replid} 0\r\n".encode('utf-8')
        rdb_binary = get_empty_rdb_binary()
        rdb_response = encode_rdb_file_response(rdb_binary)
        response += rdb_response
        return response
    elif command == "INFO":
        info_response = f"role:{server_role}\r\nmaster_replid:{master_replid}\r\nmaster_repl_offset:{master_repl_offset}"
        return encode_bulk_string(info_response)
    elif command == "WATCH":
        if len(command_parts) < 2:
            return b"-ERR wrong number of arguments for 'watch' command\r\n"
        return b"+OK\r\n"
    elif command == "UNWATCH":
        return b"+OK\r\n"
    elif command == "SET":
        if len(command_parts) < 3:
            return b"-ERR wrong number of arguments for 'set' command\r\n"
        
        key = command_parts[1]
        value = command_parts[2]
        expiry_ms = None
        
        i = 3
        while i < len(command_parts):
            option = command_parts[i].upper()
            if option == "EX":
                if i + 1 < len(command_parts):
                    try:
                        seconds = int(command_parts[i + 1])
                        expiry_ms = seconds * 1000
                        i += 2
                    except ValueError:
                        return b"-ERR invalid expire time in set\r\n"
                else:
                    return b"-ERR syntax error\r\n"
            elif option == "PX":
                if i + 1 < len(command_parts):
                    try:
                        expiry_ms = int(command_parts[i + 1])
                        i += 2
                    except ValueError:
                        return b"-ERR invalid expire time in set\r\n"
                else:
                    return b"-ERR syntax error\r\n"
            else:
                i += 1
        
        with store_lock:
            store[key] = value
            if expiry_ms is not None:
                expiry_times[key] = time.time() * 1000 + expiry_ms
            else:
                expiry_times.pop(key, None)
        
        if not is_propagated:
            mark_key_dirty(key)
        
        return b"+OK\r\n"
    elif command == "GET":
        if len(command_parts) < 2:
            return b"-ERR wrong number of arguments for 'get' command\r\n"
        
        key = command_parts[1]
        with store_lock:
            if is_key_expired(key):
                value = None
            else:
                value = store.get(key)
        
        if value is None:
            return encode_null_bulk_string()
        else:
            return encode_bulk_string(value)
    elif command == "INCR":
        if len(command_parts) < 2:
            return b"-ERR wrong number of arguments for 'incr' command\r\n"
        
        key = command_parts[1]
        
        with store_lock:
            if is_key_expired(key):
                value = None
            else:
                value = store.get(key)
            
            if value is None:
                store[key] = "1"
                new_value = 1
                expiry_times.pop(key, None)
            else:
                try:
                    int_value = int(value)
                    new_value = int_value + 1
                    store[key] = str(new_value)
                except ValueError:
                    return b"-ERR value is not an integer or out of range\r\n"
        
        if not is_propagated:
            mark_key_dirty(key)
        
        return encode_integer(new_value)
    elif command == "TYPE":
        if len(command_parts) < 2:
            return b"-ERR wrong number of arguments for 'type' command\r\n"
        
        key = command_parts[1]
        key_type = get_key_type(key)
        return encode_simple_string(key_type)
    elif command == "RPUSH":
        if len(command_parts) < 3:
            return b"-ERR wrong number of arguments for 'rpush' command\r\n"
        
        key = command_parts[1]
        elements = command_parts[2:]
        
        with store_lock:
            if is_key_expired(key):
                store[key] = []
            
            if key not in store:
                store[key] = []
            
            current_value = store[key]
            
            if isinstance(current_value, list):
                for element in elements:
                    current_value.append(element)
                list_length = len(current_value)
            else:
                return b"-ERR WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        
        if not is_propagated:
            mark_key_dirty(key)
        
        notify_blocked_clients(key, elements[0])
        return encode_integer(list_length)
    elif command == "LPUSH":
        if len(command_parts) < 3:
            return b"-ERR wrong number of arguments for 'lpush' command\r\n"
        
        key = command_parts[1]
        elements = command_parts[2:]
        
        with store_lock:
            if is_key_expired(key):
                store[key] = []
            
            if key not in store:
                store[key] = []
            
            current_value = store[key]
            
            if isinstance(current_value, list):
                for element in elements:
                    current_value.insert(0, element)
                list_length = len(current_value)
            else:
                return b"-ERR WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        
        if not is_propagated:
            mark_key_dirty(key)
        
        notify_blocked_clients(key, elements[0])
        return encode_integer(list_length)
    elif command == "LRANGE":
        if len(command_parts) < 4:
            return b"-ERR wrong number of arguments for 'lrange' command\r\n"
        
        key = command_parts[1]
        
        try:
            start = int(command_parts[2])
            stop = int(command_parts[3])
        except ValueError:
            return b"-ERR value is not an integer or out of range\r\n"
        
        with store_lock:
            if is_key_expired(key):
                value = None
            else:
                value = store.get(key)
        
        if value is None or not isinstance(value, list):
            return encode_array([])
        else:
            list_data = value
            list_length = len(list_data)
            
            start = normalize_index(start, list_length)
            stop = normalize_index(stop, list_length)
            
            if start >= list_length or start > stop:
                return encode_array([])
            else:
                if stop >= list_length:
                    stop = list_length - 1
                
                result = list_data[start:stop + 1]
                return encode_array(result)
    elif command == "LLEN":
        if len(command_parts) < 2:
            return b"-ERR wrong number of arguments for 'llen' command\r\n"
        
        key = command_parts[1]
        
        with store_lock:
            if is_key_expired(key):
                value = None
            else:
                value = store.get(key)
        
        if value is None or not isinstance(value, list):
            return encode_integer(0)
        else:
            return encode_integer(len(value))
    elif command == "LPOP":
        if len(command_parts) < 2:
            return b"-ERR wrong number of arguments for 'lpop' command\r\n"
        
        key = command_parts[1]
        count = None
        
        if len(command_parts) >= 3:
            try:
                count = int(command_parts[2])
                if count < 0:
                    return b"-ERR count should be a positive integer\r\n"
            except ValueError:
                return b"-ERR value is not an integer or out of range\r\n"
        
        with store_lock:
            if is_key_expired(key):
                value = None
            else:
                value = store.get(key)
            
            if value is None or not isinstance(value, list):
                if count is None:
                    return encode_null_bulk_string()
                else:
                    return encode_array([])
            else:
                if len(value) == 0:
                    if count is None:
                        return encode_null_bulk_string()
                    else:
                        return encode_array([])
                else:
                    if count is None:
                        element = value.pop(0)
                        return encode_bulk_string(element)
                    else:
                        elements_to_remove = min(count, len(value))
                        removed_elements = []
                        for _ in range(elements_to_remove):
                            removed_elements.append(value.pop(0))
                        return encode_array(removed_elements)
    elif command == "BLPOP":
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'blpop' command")

        keys = command_parts[1:-1]
        try:
            timeout = float(command_parts[-1])
        except ValueError:
            return encode_error("ERR timeout is not a float or out of range")

        if timeout < 0:
            return encode_error("ERR timeout is negative")

        with store_lock:
            for key in keys:
                if is_key_expired(key):
                    continue
                val = store.get(key)
                if isinstance(val, list) and len(val) > 0:
                    element = val.pop(0)
                    return encode_array([key, element])

        event = threading.Event()
        waiter = (threading.current_thread(), event)

        with blocked_clients_lock:
            for key in keys:
                blocked_clients.setdefault(key, []).append(waiter)

        woken = event.wait(timeout=timeout if timeout > 0 else None)

        with blocked_clients_lock:
            for key in keys:
                if key in blocked_clients:
                    blocked_clients[key] = [
                        w for w in blocked_clients[key] if w is not waiter
                    ]
                    if not blocked_clients[key]:
                        del blocked_clients[key]

        if not woken:
            return encode_null_array()

        with store_lock:
            for key in keys:
                if is_key_expired(key):
                    continue
                val = store.get(key)
                if isinstance(val, list) and len(val) > 0:
                    element = val.pop(0)
                    return encode_array([key, element])

        return encode_null_array()
    elif command == "ZADD":
        if len(command_parts) < 4:
            return encode_error("ERR wrong number of arguments for 'zadd' command")
        
        key = command_parts[1]
        i = 2
        nx_xx_flag = None
        ch_flag = False
        
        while i < len(command_parts):
            opt = command_parts[i].upper()
            if opt == "NX":
                nx_xx_flag = "NX"
                i += 1
            elif opt == "XX":
                nx_xx_flag = "XX"
                i += 1
            elif opt == "CH":
                ch_flag = True
                i += 1
            else:
                break
        
        remaining = command_parts[i:]
        if len(remaining) % 2 != 0:
            return encode_error("ERR syntax error")
        
        pairs = []
        for j in range(0, len(remaining), 2):
            try:
                score = float(remaining[j])
                member = remaining[j + 1]
                pairs.append((score, member))
            except ValueError:
                return encode_error("ERR value is not a valid float")
        
        with store_lock:
            if is_key_expired(key):
                store[key] = {}
            
            if key not in store:
                store[key] = {}
            
            zset = store[key]
            
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            added_count = 0
            updated_count = 0
            
            for score, member in pairs:
                member_exists = member in zset
                
                if nx_xx_flag == "NX" and member_exists:
                    continue
                elif nx_xx_flag == "XX" and not member_exists:
                    continue
                
                if member_exists:
                    old_score = zset[member]
                    if old_score != score:
                        updated_count += 1
                        zset[member] = score
                else:
                    added_count += 1
                    zset[member] = score
        
        if not is_propagated:
            mark_key_dirty(key)
        
        if ch_flag:
            return encode_integer(added_count + updated_count)
        else:
            return encode_integer(added_count)
    elif command == "ZREM":
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'zrem' command")
        
        key = command_parts[1]
        members_to_remove = command_parts[2:]
        
        with store_lock:
            if is_key_expired(key) or key not in store:
                return encode_integer(0)
            
            zset = store[key]
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            removed_count = 0
            for member in members_to_remove:
                if member in zset:
                    del zset[member]
                    removed_count += 1
        
        if not is_propagated:
            mark_key_dirty(key)
        
        return encode_integer(removed_count)
    elif command == "ZCARD":
        if len(command_parts) < 2:
            return encode_error("ERR wrong number of arguments for 'zcard' command")
        
        key = command_parts[1]
        
        with store_lock:
            if is_key_expired(key) or key not in store:
                return encode_integer(0)
            
            zset = store[key]
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            return encode_integer(len(zset))
    elif command == "ZRANK":
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'zrank' command")
        
        key = command_parts[1]
        member = command_parts[2]
        
        with store_lock:
            if is_key_expired(key) or key not in store:
                return encode_null_bulk_string()
            
            zset = store[key]
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            if member not in zset:
                return encode_null_bulk_string()
            
            members_with_scores = [(score, m) for m, score in zset.items()]
            members_with_scores.sort(key=lambda x: (x[0], x[1]))
            
            for rank, (_, m) in enumerate(members_with_scores):
                if m == member:
                    return encode_integer(rank)
            
            return encode_null_bulk_string()
    elif command == "ZRANGE":
        if len(command_parts) < 4:
            return encode_error("ERR wrong number of arguments for 'zrange' command")
        
        key = command_parts[1]
        
        try:
            start = int(command_parts[2])
            stop = int(command_parts[3])
        except ValueError:
            return encode_error("ERR value is not an integer or out of range")
        
        withscores = False
        if len(command_parts) > 4 and command_parts[4].upper() == "WITHSCORES":
            withscores = True
        
        with store_lock:
            if is_key_expired(key) or key not in store:
                return encode_array([])
            
            zset = store[key]
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            members_with_scores = [(score, m) for m, score in zset.items()]
            members_with_scores.sort(key=lambda x: (x[0], x[1]))
            
            zset_length = len(members_with_scores)
            start = normalize_index(start, zset_length)
            stop = normalize_index(stop, zset_length)
            
            if start >= zset_length or start > stop:
                return encode_array([])
            
            if stop >= zset_length:
                stop = zset_length - 1
            
            result = []
            for idx in range(start, stop + 1):
                score, member = members_with_scores[idx]
                result.append(member)
                if withscores:
                    result.append(str(int(score) if score == int(score) else score))
            
            return encode_array(result)
    elif command == "ZSCORE":
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'zscore' command")
        
        key = command_parts[1]
        member = command_parts[2]
        
        with store_lock:
            if is_key_expired(key) or key not in store:
                return encode_null_bulk_string()
            
            zset = store[key]
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            if member not in zset:
                return encode_null_bulk_string()
            
            score = zset[member]
            if score == int(score):
                return encode_bulk_string(str(int(score)))
            else:
                return encode_bulk_string(str(score))
    elif command == "GEOADD":
        if len(command_parts) < 5:
            return encode_error("ERR wrong number of arguments for 'geoadd' command")
        
        key = command_parts[1]
        args = command_parts[2:]
        if len(args) % 3 != 0:
            return encode_error("ERR syntax error")
        
        locations = []
        for i in range(0, len(args), 3):
            longitude_str = args[i]
            latitude_str = args[i + 1]
            member = args[i + 2]
            
            try:
                longitude = float(longitude_str)
                latitude = float(latitude_str)
            except ValueError:
                return encode_error("ERR valid longitude,latitude expected")
            
            is_valid, _ = validate_geoadd_coordinates(longitude, latitude)
            if not is_valid:
                return encode_error(f"ERR invalid longitude,latitude pair {longitude},{latitude}")
            
            geohash_score = geohash_encode(latitude, longitude)
            locations.append((member, geohash_score))
        
        with store_lock:
            if is_key_expired(key):
                store[key] = {}
            
            if key not in store:
                store[key] = {}
            
            zset = store[key]
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            added_count = 0
            for member, geohash_score in locations:
                if member not in zset:
                    added_count += 1
                zset[member] = geohash_score
        
        if not is_propagated:
            mark_key_dirty(key)
        
        return encode_integer(added_count)
    elif command == "GEOPOS":
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'geopos' command")
        
        key = command_parts[1]
        members = command_parts[2:]
        
        with store_lock:
            if is_key_expired(key) or key not in store:
                result = b"*" + str(len(members)).encode() + b"\r\n"
                for _ in members:
                    result += encode_null_array()
                return result
            
            zset = store[key]
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            response = b"*" + str(len(members)).encode() + b"\r\n"
            for member in members:
                if member in zset:
                    score = zset[member]
                    latitude, longitude = geohash_decode(score)
                    response += b"*2\r\n"
                    response += encode_bulk_string(str(longitude))
                    response += encode_bulk_string(str(latitude))
                else:
                    response += encode_null_array()
            
            return response
    elif command == "GEODIST":
        if len(command_parts) < 4:
            return encode_error("ERR wrong number of arguments for 'geodist' command")
        
        key = command_parts[1]
        member1 = command_parts[2]
        member2 = command_parts[3]
        
        unit = "m"
        if len(command_parts) > 4:
            unit = command_parts[4].lower()
        
        valid_units = {"m", "km", "ft", "mi"}
        if unit not in valid_units:
            return encode_error("ERR unsupported unit provided. please use M, KM, FT, MI")
        
        with store_lock:
            if is_key_expired(key) or key not in store:
                return encode_null_bulk_string()
            
            zset = store[key]
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            if member1 not in zset or member2 not in zset:
                return encode_null_bulk_string()
            
            lat1, lon1 = geohash_decode(zset[member1])
            lat2, lon2 = geohash_decode(zset[member2])
            distance_meters = haversine_distance(lat1, lon1, lat2, lon2)
            distance = convert_distance_unit(distance_meters, unit)
            
            return encode_bulk_string(str(distance))
    elif command == "GEOSEARCH":
        if len(command_parts) < 8:
            return encode_error("ERR wrong number of arguments for 'geosearch' command")
        
        key = command_parts[1]
        
        if command_parts[2].upper() != "FROMLONLAT":
            return encode_error("ERR syntax error")
        
        try:
            search_lon = float(command_parts[3])
            search_lat = float(command_parts[4])
        except (ValueError, IndexError):
            return encode_error("ERR valid longitude,latitude expected")
        
        if command_parts[5].upper() != "BYRADIUS":
            return encode_error("ERR syntax error")
        
        try:
            radius_value = float(command_parts[6])
            radius_unit = command_parts[7].lower()
        except (ValueError, IndexError):
            return encode_error("ERR syntax error")
        
        valid_units = {"m", "km", "ft", "mi"}
        if radius_unit not in valid_units:
            return encode_error("ERR unsupported unit provided. please use M, KM, FT, MI")
        
        if radius_unit == "m":
            radius_meters = radius_value
        elif radius_unit == "km":
            radius_meters = radius_value * 1000.0
        elif radius_unit == "ft":
            radius_meters = radius_value / 3.28084
        elif radius_unit == "mi":
            radius_meters = radius_value * 1609.34
        
        with store_lock:
            if is_key_expired(key) or key not in store:
                return encode_array([])
            
            zset = store[key]
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            matching_locations = []
            for member, score in zset.items():
                member_lat, member_lon = geohash_decode(score)
                distance = haversine_distance(search_lat, search_lon, member_lat, member_lon)
                if distance <= radius_meters:
                    matching_locations.append(member)
            
            return encode_array(matching_locations)
    elif command == "XADD":
        if len(command_parts) < 4:
            return encode_error("ERR wrong number of arguments for 'xadd' command")
        
        key = command_parts[1]
        stream_id_str = command_parts[2]
        field_values = command_parts[3:]
        
        if len(field_values) % 2 != 0:
            return encode_error("ERR wrong number of arguments for 'xadd' command")
        
        with store_lock:
            if key not in store:
                store[key] = {
                    "_stream_entries": [],
                    "_last_id": None
                }
            
            stream_obj = store[key]
            if not isinstance(stream_obj, dict) or "_stream_entries" not in stream_obj:
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            last_id_str = stream_obj.get("_last_id")
            is_valid, error_msg, final_id = is_stream_id_valid(stream_id_str, last_id_str)
            if not is_valid:
                return encode_error(error_msg)
            
            kv_dict = {}
            for i in range(0, len(field_values), 2):
                kv_dict[field_values[i]] = field_values[i + 1]
            
            stream_obj["_stream_entries"].append((final_id, kv_dict))
            stream_obj["_last_id"] = final_id
            notify_blocked_streams(key)
        
        if not is_propagated:
            mark_key_dirty(key)
        
        return encode_bulk_string(final_id)
    elif command == "XRANGE":
        if len(command_parts) < 4:
            return encode_error("ERR wrong number of arguments for 'xrange' command")
        
        key = command_parts[1]
        start_str = command_parts[2]
        end_str = command_parts[3]
        
        count = None
        if len(command_parts) >= 6 and command_parts[4].upper() == "COUNT":
            try:
                count = int(command_parts[5])
            except ValueError:
                return encode_error("ERR value is not an integer or out of range")
        
        with store_lock:
            if key not in store:
                return encode_array([])
            
            stream_obj = store[key]
            if not isinstance(stream_obj, dict) or "_stream_entries" not in stream_obj:
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            entries = stream_obj["_stream_entries"]
            
            try:
                if start_str == "-":
                    start_ms, start_seq = 0, 0
                else:
                    start_ms, start_seq = parse_range_id(start_str)
                    if start_seq is None:
                        start_seq = 0
                
                if end_str == "+":
                    end_ms, end_seq = 2**63 - 1, 2**63 - 1
                else:
                    end_ms, end_seq = parse_range_id(end_str)
                    if end_seq is None:
                        end_seq = 2**63 - 1
            except ValueError:
                return encode_error("ERR invalid range")
            
            result = []
            for entry_id, kv_dict in entries:
                entry_ms, entry_seq = parse_stream_id(entry_id)
                if compare_stream_ids(entry_ms, entry_seq, start_ms, start_seq) >= 0 and \
                   compare_stream_ids(entry_ms, entry_seq, end_ms, end_seq) <= 0:
                    kv_array = []
                    for field, value in kv_dict.items():
                        kv_array.append(field)
                        kv_array.append(value)
                    result.append([entry_id, kv_array])
            
            if count is not None and count > 0:
                result = result[:count]
            
            return encode_nested_array(result)
    elif command == "XREAD":
        upper_parts = [part.upper() for part in command_parts]

        try:
            streams_idx = upper_parts.index("STREAMS")
        except ValueError:
            return encode_error("ERR syntax error")
        
        count = None
        block_ms = None
        i = 1
        while i < streams_idx:
            option = upper_parts[i]
            if option == "COUNT":
                if i + 1 < streams_idx:
                    try:
                        count = int(command_parts[i + 1])
                        i += 2
                    except ValueError:
                        return encode_error("ERR value is not an integer or out of range")
                else:
                    return encode_error("ERR syntax error")
            elif option == "BLOCK":
                if i + 1 < streams_idx:
                    try:
                        block_ms = int(command_parts[i + 1])
                        i += 2
                    except ValueError:
                        return encode_error("ERR value is not an integer or out of range")
                else:
                    return encode_error("ERR syntax error")
            else:
                i += 1
        
        args_after_streams = command_parts[streams_idx + 1:]
        num_args = len(args_after_streams)
        
        if num_args % 2 != 0:
            return encode_error("ERR syntax error")
        
        num_streams = num_args // 2
        stream_keys = args_after_streams[:num_streams]
        stream_ids = args_after_streams[num_streams:]
        
        with store_lock:
            initial_state = {}
            for stream_key in stream_keys:
                if stream_key in store:
                    stream_obj = store[stream_key]
                    if isinstance(stream_obj, dict) and "_stream_entries" in stream_obj:
                        initial_state[stream_key] = len(stream_obj["_stream_entries"])
                    else:
                        initial_state[stream_key] = 0
                else:
                    initial_state[stream_key] = 0
        
        with store_lock:
            result = []
            has_data = False
            
            for stream_key, stream_id_str in zip(stream_keys, stream_ids):
                if stream_id_str == "$":
                    continue
                
                if stream_key not in store:
                    continue
                
                stream_obj = store[stream_key]
                if not isinstance(stream_obj, dict) or "_stream_entries" not in stream_obj:
                    return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
                
                entries = stream_obj["_stream_entries"]
                matching_entries = get_stream_entries_after_id(entries, stream_id_str)
                
                if count is not None and count > 0:
                    matching_entries = matching_entries[:count]
                
                if matching_entries:
                    result.append([stream_key, matching_entries])
                    has_data = True
        
        if has_data and "$" not in stream_ids:
            return encode_streams_response(result)
        
        if block_ms is not None:
            event = threading.Event()
            conn_id_val = id(threading.current_thread())
            context = {
                'stream_keys': stream_keys,
                'stream_ids': stream_ids,
                'count': count,
                'initial_state': initial_state,
                'event': event
            }
            
            with blocked_streams_lock:
                for stream_key in stream_keys:
                    blocked_streams.setdefault(stream_key, []).append((conn_id_val, context))
            
            event.wait(timeout=block_ms / 1000.0 if block_ms > 0 else None)
            
            with blocked_streams_lock:
                for stream_key in stream_keys:
                    if stream_key in blocked_streams:
                        blocked_streams[stream_key] = [(c, ctx) for c, ctx in blocked_streams[stream_key] if c != conn_id_val]
                        if not blocked_streams[stream_key]:
                            del blocked_streams[stream_key]
            
            with store_lock:
                result = []
                for stream_key, stream_id_str in zip(stream_keys, stream_ids):
                    if stream_key not in store:
                        continue
                    
                    stream_obj = store[stream_key]
                    if not isinstance(stream_obj, dict) or "_stream_entries" not in stream_obj:
                        return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
                    
                    entries = stream_obj["_stream_entries"]
                    
                    if stream_id_str == "$":
                        initial_count = initial_state.get(stream_key, 0)
                        matching_entries = []
                        for idx, (entry_id, kv_dict) in enumerate(entries):
                            if idx >= initial_count:
                                kv_array = []
                                for field, value in kv_dict.items():
                                    kv_array.append(field)
                                    kv_array.append(value)
                                matching_entries.append([entry_id, kv_array])
                    else:
                        matching_entries = get_stream_entries_after_id(entries, stream_id_str)
                    
                    if count is not None and count > 0:
                        matching_entries = matching_entries[:count]
                    
                    if matching_entries:
                        result.append([stream_key, matching_entries])
            
            if result:
                return encode_streams_response(result)
            else:
                return encode_null_array()
        
        if result:
            return encode_streams_response(result)
        else:
            return encode_null_array()
    elif command == "SETBIT":
        if len(command_parts) < 4:
            return encode_error("ERR wrong number of arguments for 'setbit' command")
        
        key = command_parts[1]
        
        try:
            offset = int(command_parts[2])
            value = int(command_parts[3])
        except ValueError:
            return encode_error("ERR value is not an integer or out of range")
        
        if offset < 0 or offset > 536870911:
            return encode_error("ERR bit offset is not an integer or out of range")
        
        if value not in (0, 1):
            return encode_error("ERR bit is not an integer or out of range")
        
        with store_lock:
            if is_key_expired(key):
                bitmap_bytes = bytearray()
            else:
                if key in store:
                    existing = store[key]
                    if isinstance(existing, bytes):
                        bitmap_bytes = bytearray(existing)
                    else:
                        return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
                else:
                    bitmap_bytes = bytearray()
            
            byte_offset = offset // 8
            bit_offset = 7 - (offset % 8)
            
            if byte_offset >= len(bitmap_bytes):
                bitmap_bytes.extend(bytearray(byte_offset + 1 - len(bitmap_bytes)))
            
            old_byte = bitmap_bytes[byte_offset]
            old_bit = (old_byte >> bit_offset) & 1
            
            if value == 1:
                bitmap_bytes[byte_offset] |= (1 << bit_offset)
            else:
                bitmap_bytes[byte_offset] &= ~(1 << bit_offset)
            
            store[key] = bytes(bitmap_bytes)
            expiry_times.pop(key, None)
        
        if not is_propagated:
            mark_key_dirty(key)
        
        return encode_integer(old_bit)
    elif command == "GETBIT":
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'getbit' command")
        
        key = command_parts[1]
        
        try:
            offset = int(command_parts[2])
        except ValueError:
            return encode_error("ERR value is not an integer or out of range")
        
        if offset < 0 or offset > 536870911:
            return encode_error("ERR bit offset is not an integer or out of range")
        
        with store_lock:
            if is_key_expired(key) or key not in store:
                return encode_integer(0)
            
            existing = store[key]
            if isinstance(existing, bytes):
                bitmap_bytes = bytearray(existing)
            elif isinstance(existing, str):
                bitmap_bytes = bytearray(existing.encode("utf-8"))
            else:
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            byte_offset = offset // 8
            bit_offset = 7 - (offset % 8)
            
            if byte_offset >= len(bitmap_bytes):
                return encode_integer(0)
            
            byte_val = bitmap_bytes[byte_offset]
            bit_val = (byte_val >> bit_offset) & 1
            
            return encode_integer(bit_val)
    elif command == "BITCOUNT":
        if len(command_parts) < 2:
            return encode_error("ERR wrong number of arguments for 'bitcount' command")
        
        key = command_parts[1]
        start = None
        end = None
        
        if len(command_parts) >= 4:
            try:
                start = int(command_parts[2])
                end = int(command_parts[3])
            except ValueError:
                return encode_error("ERR value is not an integer or out of range")
        
        with store_lock:
            if is_key_expired(key) or key not in store:
                return encode_integer(0)
            
            existing = store[key]
            if isinstance(existing, bytes):
                bitmap_bytes = bytearray(existing)
            else:
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            if start is None:
                bytes_to_count = bitmap_bytes
            else:
                length = len(bitmap_bytes)
                if start < 0:
                    start = max(0, length + start)
                if end < 0:
                    end = max(0, length + end)
                
                start = max(0, min(start, length))
                end = max(0, min(end, length))
                
                if start > end:
                    bytes_to_count = bytearray()
                else:
                    bytes_to_count = bitmap_bytes[start:end + 1]
            
            bit_count = 0
            for byte in bytes_to_count:
                while byte:
                    byte &= byte - 1
                    bit_count += 1
            
            return encode_integer(bit_count)
    elif command == "STRLEN":
        if len(command_parts) < 2:
            return encode_error("ERR wrong number of arguments for 'strlen' command")
        
        key = command_parts[1]
        
        with store_lock:
            if is_key_expired(key) or key not in store:
                return encode_integer(0)
            
            value = store[key]
            if isinstance(value, bytes):
                return encode_integer(len(value))
            elif isinstance(value, str):
                return encode_integer(len(value.encode('utf-8')))
            else:
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
    elif command == "BITOP":
        if len(command_parts) < 4:
            return encode_error("ERR wrong number of arguments for 'bitop' command")
        
        operation = command_parts[1].upper()
        dest_key = command_parts[2]
        source_keys = command_parts[3:]
        
        if operation not in ("AND", "OR", "XOR", "NOT"):
            return encode_error("ERR syntax error")
        
        if operation == "NOT" and len(source_keys) != 1:
            return encode_error("ERR BITOP NOT takes exactly 1 source key")
        elif len(source_keys) < 1:
            return encode_error("ERR at least 1 source key is needed for BITOP")
        
        with store_lock:
            source_bitmaps = []
            max_len = 0
            
            for src_key in source_keys:
                if is_key_expired(src_key) or src_key not in store:
                    bitmap_bytes = bytearray()
                else:
                    existing = store[src_key]
                    if isinstance(existing, bytes):
                        bitmap_bytes = bytearray(existing)
                    else:
                        return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
                
                source_bitmaps.append(bitmap_bytes)
                max_len = max(max_len, len(bitmap_bytes))
            
            for i in range(len(source_bitmaps)):
                if len(source_bitmaps[i]) < max_len:
                    source_bitmaps[i].extend(bytearray(max_len - len(source_bitmaps[i])))
            
            if operation == "AND":
                result_bitmap = bytearray([0xFF] * max_len) if max_len > 0 else bytearray()
                for src_bitmap in source_bitmaps:
                    for i in range(max_len):
                        result_bitmap[i] &= src_bitmap[i]
            elif operation == "OR":
                result_bitmap = bytearray([0x00] * max_len) if max_len > 0 else bytearray()
                for src_bitmap in source_bitmaps:
                    for i in range(max_len):
                        result_bitmap[i] |= src_bitmap[i]
            elif operation == "XOR":
                result_bitmap = bytearray([0x00] * max_len) if max_len > 0 else bytearray()
                for src_bitmap in source_bitmaps:
                    for i in range(max_len):
                        result_bitmap[i] ^= src_bitmap[i]
            elif operation == "NOT":
                result_bitmap = bytearray()
                if len(source_bitmaps) > 0:
                    result_bitmap = bytearray([~byte & 0xFF for byte in source_bitmaps[0]])
            
            store[dest_key] = bytes(result_bitmap)
            expiry_times.pop(dest_key, None)
            
            return encode_integer(len(result_bitmap))
    elif command == "ACL":
      if len(command_parts) < 2:
        return encode_error("ERR wrong number of arguments for 'acl' command")

      subcommand = command_parts[1].upper()
      if subcommand == "GETUSER":
        if len(command_parts) < 3:
          return encode_error(
              "ERR wrong number of arguments for 'acl|getuser' command"
          )

        username = command_parts[2]
        with acl_users_lock:
          user_info = acl_users.get(username)
          if user_info is None:
            return encode_null_bulk_string()
          return encode_acl_user(user_info)
      elif subcommand == "WHOAMI":
          with authenticated_users_lock:
              username = authenticated_users.get(conn_id, "default") if conn_id is not None else "default"
          return encode_bulk_string(username)
      elif subcommand == "SETUSER":
        if len(command_parts) < 3:
          return encode_error(
              "ERR wrong number of arguments for 'acl|setuser' command"
          )

        username = command_parts[2]
        rules = command_parts[3:]

        with acl_users_lock:
          user_info = acl_users.get(username)
          if user_info is None:
            return encode_error(f"ERR User '{username}' not found")

          for rule in rules:
            if rule.startswith(">") and len(rule) > 1:
              password = rule[1:]
              pwd_hash = hashlib.sha256(password.encode("utf-8")).hexdigest()
              user_info["passwords"].add(pwd_hash)
              user_info["flags"].discard("nopass")

        return encode_simple_string("OK")
      else:
        return encode_error(
            f"ERR unknown subcommand '{command_parts[1]}' for 'acl' command"
        )
    elif command == "AUTH":
      if len(command_parts) != 3:
        return encode_error("ERR wrong number of arguments for 'auth' command")

      username = command_parts[1]
      password = command_parts[2]
      password_hash = hashlib.sha256(password.encode("utf-8")).hexdigest()

      with acl_users_lock:
        user_info = acl_users.get(username)
        if user_info is None:
          return encode_error(
              "WRONGPASS invalid username-password pair or user is disabled."
          )

        flags = user_info.get("flags", set())
        passwords = user_info.get("passwords", set())

        if "nopass" in flags or password_hash in passwords:
          if conn_id is not None:
            with authenticated_users_lock:
              authenticated_users[conn_id] = username
            with authenticated_connections_lock:
              authenticated_connections[conn_id] = True
          return encode_simple_string("OK")

        return encode_error(
            "WRONGPASS invalid username-password pair or user is disabled."
        )
    else:
      return encode_error("ERR unknown command")


def get_stream_entries_after_id(entries, stream_id_str):
    """
    Get entries from a stream that come after the specified ID.
    """
    if stream_id_str == "$":
        return []
    elif stream_id_str == "-":
        result = []
        for entry_id, kv_dict in entries:
            kv_array = []
            for field, value in kv_dict.items():
                kv_array.append(field)
                kv_array.append(value)
            result.append([entry_id, kv_array])
        return result
    else:
        try:
            start_ms, start_seq = parse_stream_id(stream_id_str)
            if start_ms is None:
                return []
            
            matching_entries = []
            for entry_id, kv_dict in entries:
                entry_ms, entry_seq = parse_stream_id(entry_id)
                if compare_stream_ids(entry_ms, entry_seq, start_ms, start_seq) > 0:
                    kv_array = []
                    for field, value in kv_dict.items():
                        kv_array.append(field)
                        kv_array.append(value)
                    matching_entries.append([entry_id, kv_array])
            
            return matching_entries
        except:
            return []


def is_key_expired(key):
    """Check if a key has expired. Remove it if it has."""
    if key not in expiry_times:
        return False
    
    current_time = time.time() * 1000
    expiry_time = expiry_times[key]
    
    if current_time >= expiry_time:
        store.pop(key, None)
        expiry_times.pop(key, None)
        return True
    
    return False


def get_key_type(key):
    """
    Get the type of the value stored at a key.
    """
    with store_lock:
        if is_key_expired(key):
            return "none"
        
        if key not in store:
            return "none"
        
        value = store[key]
        
        if isinstance(value, (str, bytes)):
            return "string"
        elif isinstance(value, list):
            return "list"
        elif isinstance(value, set):
            return "set"
        elif isinstance(value, dict):
            if "_stream_entries" in value:
                return "stream"
            elif len(value) > 0:
                all_numeric = True
                for v in value.values():
                    try:
                        float(v)
                    except (ValueError, TypeError):
                        all_numeric = False
                        break
                if all_numeric:
                    return "zset"
            return "hash"
        else:
            return "string"


def normalize_index(index, list_length):
    """
    Convert an index (possibly negative) to a positive index.
    """
    if index < 0:
        positive_index = list_length + index
        return 0 if positive_index < 0 else positive_index
    return index


def notify_blocked_clients(key, element):
    """
    Notify the first blocked client waiting for a key that an element is available.
    """
    with blocked_clients_lock:
        if key in blocked_clients and len(blocked_clients[key]) > 0:
            conn, event = blocked_clients[key].pop(0)
            if len(blocked_clients[key]) == 0:
                del blocked_clients[key]
            event.set()
            return True
    return False


def notify_blocked_streams(key):
    """
    Notify all blocked clients waiting for a stream that new data is available.
    """
    notified_count = 0
    with blocked_streams_lock:
        if key in blocked_streams and len(blocked_streams[key]) > 0:
            to_notify = blocked_streams[key][:]
            blocked_streams[key] = []
            del blocked_streams[key]
            
            for conn, context in to_notify:
                context['event'].set()
                notified_count += 1
    
    return notified_count


def generate_stream_id(current_timestamp_ms, entry_count_at_ms):
    return f"{current_timestamp_ms}-{entry_count_at_ms}"


def parse_stream_id(stream_id_str):
    if stream_id_str == "$":
        return "\\$", "\\$"
    if stream_id_str == "*":
        return None, None
    
    try:
        parts = stream_id_str.split('-')
        if len(parts) != 2:
            return None, None
        milliseconds_time = int(parts[0])
        if parts[1] == "*":
            return milliseconds_time, None
        sequence_number = int(parts[1])
        return milliseconds_time, sequence_number
    except (ValueError, AttributeError):
        return None, None


def parse_range_id(range_id_str):
    if range_id_str == "-":
        return 0, 0
    elif range_id_str == "+":
        return 2**63 - 1, 2**63 - 1
    
    try:
        if "-" in range_id_str:
            parts = range_id_str.split("-", 1)
            return int(parts[0]), int(parts[1])
        else:
            return int(range_id_str), None
    except (ValueError, AttributeError):
        raise ValueError(f"Invalid range ID: {range_id_str}")


def compare_stream_ids(id1_ms, id1_seq, id2_ms, id2_seq):
    if id1_ms < id2_ms:
        return -1
    elif id1_ms > id2_ms:
        return 1
    else:
        if id1_seq < id2_seq:
            return -1
        elif id1_seq > id2_seq:
            return 1
        else:
            return 0


def is_stream_id_valid(new_id_str, last_id_str=None):
    new_ms, new_seq = parse_stream_id(new_id_str)
    
    if new_ms is None and new_seq is None:
        current_time_ms = int(time.time() * 1000)
        if last_id_str is not None:
            last_ms, last_seq = parse_stream_id(last_id_str)
            if last_ms is None or last_seq is None:
                return False, "ERR invalid last stream ID", None
            if current_time_ms > last_ms:
                return True, None, f"{current_time_ms}-0"
            elif current_time_ms == last_ms:
                return True, None, f"{current_time_ms}-{last_seq + 1}"
            else:
                return True, None, f"{last_ms + 1}-0"
        else:
            final_id = f"{current_time_ms}-1" if current_time_ms == 0 else f"{current_time_ms}-0"
            return True, None, final_id
    
    if new_seq is None:
        if last_id_str is not None:
            last_ms, last_seq = parse_stream_id(last_id_str)
            if last_ms is None:
                return False, "ERR invalid last stream ID", None
            if new_ms > last_ms:
                return True, None, f"{new_ms}-0"
            elif new_ms == last_ms:
                if last_seq is None:
                    return False, "ERR invalid last stream ID sequence", None
                return True, None, f"{new_ms}-{last_seq + 1}"
            else:
                return False, "ERR The ID specified in XADD is equal or smaller than the target stream top item", None
        else:
            final_id = f"{new_ms}-1" if new_ms == 0 else f"{new_ms}-0"
            return True, None, final_id
    
    if new_ms == 0 and new_seq == 0:
        return False, "ERR The ID specified in XADD must be greater than 0-0", None
    
    if last_id_str is not None:
        last_ms, last_seq = parse_stream_id(last_id_str)
        if last_ms is None:
            return False, "ERR invalid last stream ID", None
        if last_seq is None:
            return False, "ERR invalid last stream ID sequence", None
        
        if new_ms > last_ms:
            return True, None, new_id_str
        elif new_ms == last_ms:
            if new_seq > last_seq:
                return True, None, new_id_str
            else:
                return False, "ERR The ID specified in XADD is equal or smaller than the target stream top item", None
        else:
            return False, "ERR The ID specified in XADD is equal or smaller than the target stream top item", None
    
    return True, None, new_id_str


def handle_replica_ack(replica_addr, offset):
    with replica_acks_lock:
        replica_acks[replica_addr] = offset
        print(f"Replica {replica_addr} acknowledged offset {offset}")


def handle_client(conn, addr):
    """Handle a single client connection."""
    global active_connections
    
    print(f"Client connected: {addr}")
    
    with connections_lock:
        active_connections += 1
    
    conn_id = id(conn)
    with transaction_states_lock:
        transaction_states[conn_id] = {
            "in_transaction": False,
            "queued_commands": []
        }
    
    with watched_keys_lock:
        watched_keys[conn_id] = set()
    
    with dirty_watched_keys_lock:
        dirty_watched_keys[conn_id] = set()
    
    with client_subscriptions_lock:
        client_subscriptions[conn_id] = set()
    
    with client_subscription_modes_lock:
        client_subscription_modes[conn_id] = False
    
    with acl_users_lock:
        default_nopass = "nopass" in acl_users.get("default", {}).get("flags", set())

    with authenticated_users_lock:
        authenticated_users[conn_id] = "default" if default_nopass else None

    with authenticated_connections_lock:
        authenticated_connections[conn_id] = default_nopass
    
    with connection_sockets_lock:
        connection_sockets[conn_id] = conn
    
    is_replica_connection = False
    replica_id = None
    
    try:
        with conn:
            while True:
                data = conn.recv(1024)
                
                if not data:
                    break
                
                command_parts = parse_resp(data)
                
                if not command_parts:
                    continue
                
                command = command_parts[0].upper()
                
                if command == "PSYNC":
                    response = execute_command(command_parts, conn_id=conn_id)
                    conn.sendall(response)
                    
                    is_replica_connection = True
                    replica_id = addr
                    
                    with replicas_lock:
                        replicas[replica_id] = conn
                    
                    with replica_acks_lock:
                        replica_acks[replica_id] = 0
                    
                    print(f"Replica connected and registered: {addr}")
                    
                    while True:
                        try:
                            data = conn.recv(1024)
                            if not data:
                                break
                            ack_command_parts = parse_resp(data)
                            if ack_command_parts and len(ack_command_parts) >= 3:
                                if ack_command_parts[0].upper() == "REPLCONF" and ack_command_parts[1].upper() == "ACK":
                                    try:
                                        offset = int(ack_command_parts[2])
                                        handle_replica_ack(replica_id, offset)
                                    except (ValueError, IndexError):
                                        pass
                        except (socket.error, BrokenPipeError):
                            break
                    break
                
                with client_subscription_modes_lock:
                    is_subscription_mode = client_subscription_modes[conn_id]
                
                if is_subscription_mode:
                    allowed_commands = ["SUBSCRIBE", "PSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "PING", "QUIT", "RESET"]
                    
                    if command in allowed_commands:
                        if command == "SUBSCRIBE":
                            for channel in command_parts[1:]:
                                with client_subscriptions_lock:
                                    client_subscriptions[conn_id].add(channel)
                                    subscription_count = len(client_subscriptions[conn_id])
                                
                                with subscribers_lock:
                                    subscribers.setdefault(channel, set()).add(conn_id)
                                
                                response = b"*3\r\n"
                                response += b"$9\r\nsubscribe\r\n"
                                response += encode_bulk_string(channel)
                                response += encode_integer(subscription_count)
                                conn.sendall(response)
                        elif command == "UNSUBSCRIBE":
                            if len(command_parts) > 1:
                                channels_to_remove = command_parts[1:]
                            else:
                                with client_subscriptions_lock:
                                    channels_to_remove = list(client_subscriptions[conn_id])
                            
                            for channel in channels_to_remove:
                                with client_subscriptions_lock:
                                    client_subscriptions[conn_id].discard(channel)
                                    subscription_count = len(client_subscriptions[conn_id])
                                
                                with subscribers_lock:
                                    if channel in subscribers:
                                        subscribers[channel].discard(conn_id)
                                        if len(subscribers[channel]) == 0:
                                            del subscribers[channel]
                                
                                response = b"*3\r\n"
                                response += b"$11\r\nunsubscribe\r\n"
                                response += encode_bulk_string(channel)
                                response += encode_integer(subscription_count)
                                conn.sendall(response)
                            
                            with client_subscriptions_lock:
                                if len(client_subscriptions[conn_id]) == 0:
                                    with client_subscription_modes_lock:
                                        client_subscription_modes[conn_id] = False
                        elif command == "PING":
                            response = b"*2\r\n$4\r\npong\r\n$0\r\n\r\n"
                            conn.sendall(response)
                        elif command == "QUIT":
                            conn.sendall(b"+OK\r\n")
                            break
                    else:
                        conn.sendall(encode_error(f"ERR can't execute '{command.lower()}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"))
                    continue
                
                if command == "SUBSCRIBE":
                    with client_subscription_modes_lock:
                        client_subscription_modes[conn_id] = True
                    
                    for channel in command_parts[1:]:
                        with client_subscriptions_lock:
                            client_subscriptions[conn_id].add(channel)
                            subscription_count = len(client_subscriptions[conn_id])
                        
                        with subscribers_lock:
                            subscribers.setdefault(channel, set()).add(conn_id)
                        
                        response = b"*3\r\n"
                        response += b"$9\r\nsubscribe\r\n"
                        response += encode_bulk_string(channel)
                        response += encode_integer(subscription_count)
                        conn.sendall(response)
                    continue
                
                with transaction_states_lock:
                    in_transaction = transaction_states[conn_id]["in_transaction"]
                
                if command == "MULTI":
                    if in_transaction:
                        conn.sendall(encode_error("ERR MULTI calls can not be nested"))
                    else:
                        with transaction_states_lock:
                            transaction_states[conn_id]["in_transaction"] = True
                            transaction_states[conn_id]["queued_commands"] = []
                        conn.sendall(encode_simple_string("OK"))
                
                elif command == "WATCH":
                    if in_transaction:
                        conn.sendall(encode_error("ERR WATCH inside MULTI is not allowed"))
                    elif len(command_parts) < 2:
                        conn.sendall(encode_error("ERR wrong number of arguments for 'watch' command"))
                    else:
                        with watched_keys_lock:
                            for key in command_parts[1:]:
                                watched_keys[conn_id].add(key)
                        conn.sendall(encode_simple_string("OK"))
                
                elif command == "UNWATCH":
                    if in_transaction:
                        conn.sendall(encode_error("ERR UNWATCH inside MULTI is not allowed"))
                    else:
                        with watched_keys_lock:
                            watched_keys[conn_id] = set()
                        with dirty_watched_keys_lock:
                            dirty_watched_keys[conn_id] = set()
                        conn.sendall(encode_simple_string("OK"))
                
                elif command == "EXEC":
                    with transaction_states_lock:
                        is_in_transaction = transaction_states[conn_id]["in_transaction"]
                        queued_commands = transaction_states[conn_id]["queued_commands"][:]
                        transaction_states[conn_id]["in_transaction"] = False
                        transaction_states[conn_id]["queued_commands"] = []
                    
                    if not is_in_transaction:
                        conn.sendall(encode_error("ERR EXEC without MULTI"))
                    else:
                        with dirty_watched_keys_lock:
                            has_dirty_keys = len(dirty_watched_keys.get(conn_id, set())) > 0
                        
                        if has_dirty_keys:
                            with watched_keys_lock:
                                watched_keys[conn_id] = set()
                            with dirty_watched_keys_lock:
                                dirty_watched_keys[conn_id] = set()
                            conn.sendall(encode_null_array())
                        else:
                            results = []
                            for queued_cmd in queued_commands:
                                cmd_response = execute_command(queued_cmd, conn_id=conn_id)
                                results.append(cmd_response)
                            
                            with watched_keys_lock:
                                watched_keys[conn_id] = set()
                            with dirty_watched_keys_lock:
                                dirty_watched_keys[conn_id] = set()
                            
                            if not results:
                                conn.sendall(encode_array([]))
                            else:
                                conn.sendall(build_array_from_responses(results))
                
                elif command == "DISCARD":
                    with transaction_states_lock:
                        is_in_transaction = transaction_states[conn_id]["in_transaction"]
                        if is_in_transaction:
                            transaction_states[conn_id]["in_transaction"] = False
                            transaction_states[conn_id]["queued_commands"] = []
                    
                    with watched_keys_lock:
                        watched_keys[conn_id] = set()
                    with dirty_watched_keys_lock:
                        dirty_watched_keys[conn_id] = set()
                    
                    if not is_in_transaction:
                        conn.sendall(encode_error("ERR DISCARD without MULTI"))
                    else:
                        conn.sendall(encode_simple_string("OK"))
                
                else:
                    if in_transaction:
                        with transaction_states_lock:
                            transaction_states[conn_id]["queued_commands"].append(command_parts)
                        conn.sendall(encode_simple_string("QUEUED"))
                    else:
                        response = execute_command(command_parts, conn_id=conn_id)
                        conn.sendall(response)
    finally:
        with connections_lock:
            active_connections -= 1
        
        with transaction_states_lock:
            transaction_states.pop(conn_id, None)
        
        with watched_keys_lock:
            watched_keys.pop(conn_id, None)
        
        with dirty_watched_keys_lock:
            dirty_watched_keys.pop(conn_id, None)
        
        with client_subscriptions_lock:
            subscribed_channels = client_subscriptions.pop(conn_id, set())
        
        with subscribers_lock:
            for channel in subscribed_channels:
                if channel in subscribers:
                    subscribers[channel].discard(conn_id)
                    if len(subscribers[channel]) == 0:
                        del subscribers[channel]
        
        with client_subscription_modes_lock:
            client_subscription_modes.pop(conn_id, None)
        
        with authenticated_users_lock:
            authenticated_users.pop(conn_id, None)
        
        with connection_sockets_lock:
            connection_sockets.pop(conn_id, None)

        with authenticated_connections_lock:
            authenticated_connections.pop(conn_id, None)

        if is_replica_connection and replica_id is not None:
            with replicas_lock:
                if replica_id in replicas:
                    try:
                        replicas[replica_id].close()
                    except:
                        pass
                    del replicas[replica_id]
                    print(f"Replica {replica_id} disconnected")
            
            with replica_acks_lock:
                replica_acks.pop(replica_id, None)
        
        print(f"Client disconnected: {addr}")


def build_array_from_responses(responses):
    if not responses:
        return b"*0\r\n"
    
    result = f"*{len(responses)}\r\n".encode('utf-8')
    for resp in responses:
        result += resp
    return result


class MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == '/metrics':
            uptime_seconds = time.time() - start_time
            with connections_lock:
                current_connections = active_connections
            
            metrics_output = f"""# HELP redis_uptime_seconds Redis server uptime in seconds
# TYPE redis_uptime_seconds gauge
redis_uptime_seconds {uptime_seconds}

# HELP redis_connections_active Number of currently active client connections
# TYPE redis_connections_active gauge
redis_connections_active {current_connections}
"""
            self.send_response(200)
            self.send_header('Content-Type', 'text/plain; version=0.0.4')
            self.end_headers()
            self.wfile.write(metrics_output.encode('utf-8'))
        else:
            self.send_response(404)
            self.send_header('Content-Type', 'text/plain')
            self.end_headers()
            self.wfile.write(b'Not Found')
    
    def log_message(self, format, *args):
        pass


def run_metrics_server(port):
    metrics_server = HTTPServer(('0.0.0.0', 8100), MetricsHandler)
    print("Prometheus metrics server listening on 0.0.0.0:8100")
    metrics_server.serve_forever()


def parse_arguments():
    global server_role, replicaof_config, replica_port, rdb_dir, rdb_dbfilename
    global aof_dir, appendonly, appenddirname, appendfilename, appendfsync
    
    port = 6379
    i = 1
    while i < len(sys.argv):
        arg = sys.argv[i]
        
        if arg == "--port" and i + 1 < len(sys.argv):
            try:
                port = int(sys.argv[i + 1])
                replica_port = port
                if port < 1 or port > 65535:
                    print(f"Error: Port number must be between 1 and 65535, got {port}")
                    sys.exit(1)
                i += 2
            except ValueError:
                print(f"Error: Port must be a valid integer, got {sys.argv[i + 1]}")
                sys.exit(1)
        elif arg == "--replicaof" and i + 1 < len(sys.argv):
            parts = sys.argv[i + 1].strip().split()
            if len(parts) == 2:
                master_host, master_port_str = parts
                next_i = i + 2
            elif len(parts) == 1 and i + 2 < len(sys.argv):
                master_host, master_port_str = parts[0], sys.argv[i + 2]
                next_i = i + 3
            else:
                print(f"Error: Invalid --replicaof argument: {sys.argv[i + 1]}")
                sys.exit(1)

            try:
                master_port = int(master_port_str)
                if master_port < 1 or master_port > 65535:
                    print(f"Error: Master port number must be between 1 and 65535, got {master_port}")
                    sys.exit(1)
                server_role = "slave"
                replicaof_config = (master_host, master_port)
                i = next_i
            except ValueError:
                print(f"Error: Master port must be a valid integer, got {master_port_str}")
                sys.exit(1)
        elif arg == "--dir" and i + 1 < len(sys.argv):
            rdb_dir = sys.argv[i + 1]
            aof_dir = rdb_dir
            i += 2
        elif arg == "--dbfilename" and i + 1 < len(sys.argv):
            rdb_dbfilename = sys.argv[i + 1]
            i += 2
        elif arg == "--appendonly" and i + 1 < len(sys.argv):
            appendonly = sys.argv[i + 1]
            i += 2
        elif arg == "--appenddirname" and i + 1 < len(sys.argv):
            appenddirname = sys.argv[i + 1]
            i += 2
        elif arg == "--appendfilename" and i + 1 < len(sys.argv):
            appendfilename = sys.argv[i + 1]
            i += 2
        elif arg == "--appendfsync" and i + 1 < len(sys.argv):
            appendfsync = sys.argv[i + 1]
            i += 2
        else:
            i += 1
    
    return port


def parse_next_resp_command(buffer):
    if not buffer or buffer[0:1] != b'*':
        return -1
    
    try:
        first_crlf = buffer.find(b'\r\n')
        if first_crlf == -1:
            return -1
        
        array_length = int(buffer[1:first_crlf].decode('utf-8'))
        pos = first_crlf + 2
        
        for _ in range(array_length):
            dollar_idx = buffer.find(b'$', pos)
            if dollar_idx == -1:
                return -1
            
            crlf_idx = buffer.find(b'\r\n', dollar_idx)
            if crlf_idx == -1:
                return -1
            
            bulk_len = int(buffer[dollar_idx + 1:crlf_idx].decode('utf-8'))
            data_start = crlf_idx + 2
            data_end = data_start + bulk_len
            
            if len(buffer) < data_end + 2:
                return -1
            
            pos = data_end + 2
        
        return pos
    except (ValueError, UnicodeDecodeError, IndexError):
        return -1


def handle_replica_connection(master_socket, initial_buffer=b""):
    global replica_offset
    
    try:
        buffer = initial_buffer
        master_socket.settimeout(1.0)

        while True:
            try:
                while len(buffer) > 0:
                    idx = parse_next_resp_command(buffer)
                    if idx == -1:
                        break

                    command_data = buffer[:idx]
                    command_parts = parse_resp(command_data)

                    if command_parts and len(command_parts) > 0:
                        command_upper = [c.upper() if isinstance(c, str) else c for c in command_parts]
                        command_name = command_upper[0] if command_upper else ""

                        if (len(command_upper) >= 3 and
                            command_upper[0] == "REPLCONF" and
                            command_upper[1] == "GETACK"):
                            with replica_offset_lock:
                                current_offset = replica_offset

                            ack_response = encode_array(["REPLCONF", "ACK", str(current_offset)])
                            try:
                                master_socket.sendall(ack_response)
                            except (socket.error, BrokenPipeError):
                                return

                            with replica_offset_lock:
                                replica_offset += len(command_data)
                        else:
                            execute_command(command_parts, is_propagated=True)
                            with replica_offset_lock:
                                replica_offset += len(command_data)

                    buffer = buffer[idx:]

                data = master_socket.recv(4096)
                if not data:
                    break

                buffer += data

            except socket.timeout:
                continue
            except (socket.error, BrokenPipeError):
                break

    finally:
        try:
            master_socket.close()
        except Exception:
            pass


def connect_to_master():
    global replicaof_config, replica_port
    
    if replicaof_config is None:
        return
    
    master_host, master_port = replicaof_config
    
    try:
        master_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        master_socket.connect((master_host, master_port))
        
        master_socket.sendall(encode_array(["PING"]))
        master_socket.recv(1024)
        
        master_socket.sendall(encode_array(["REPLCONF", "listening-port", str(replica_port)]))
        master_socket.recv(1024)
        
        master_socket.sendall(encode_array(["REPLCONF", "capa", "psync2"]))
        master_socket.recv(1024)
        
        master_socket.sendall(encode_array(["PSYNC", "?", "-1"]))
        
        buffer = b""
        remaining_buffer = b""
        fullresync_received = False
        fullresync_end_idx = None
        rdb_size = None
        rdb_consumed = False

        master_socket.settimeout(5.0)

        while not rdb_consumed:
            try:
                chunk = master_socket.recv(4096)
                if not chunk:
                    break
                buffer += chunk

                if not fullresync_received:
                    fullresync_line_end = buffer.find(b'\r\n')
                    if fullresync_line_end != -1:
                        fullresync_line = buffer[:fullresync_line_end].decode('utf-8')
                        if fullresync_line.startswith('+FULLRESYNC'):
                            fullresync_received = True
                            fullresync_end_idx = fullresync_line_end + 2

                if fullresync_received and fullresync_end_idx is not None:
                    rest = buffer[fullresync_end_idx:]
                    rdb_size_line_end = rest.find(b'\r\n')
                    if rdb_size_line_end != -1:
                        rdb_size_line = rest[:rdb_size_line_end].decode('utf-8')
                        if rdb_size_line.startswith('$'):
                            try:
                                if rdb_size is None:
                                    rdb_size = int(rdb_size_line[1:])

                                total_needed = fullresync_end_idx + rdb_size_line_end + 2 + rdb_size
                                if len(buffer) >= total_needed:
                                    remaining_buffer = buffer[total_needed:]
                                    rdb_consumed = True
                            except ValueError:
                                pass
            except socket.timeout:
                break

        if rdb_consumed:
            handle_replica_connection(master_socket, remaining_buffer)
        
    except Exception as e:
        print(f"Error connecting to master: {e}")


def create_aof_directory_and_files():
    global appendonly, aof_dir, appenddirname, appendfilename
    
    if appendonly.lower() != "yes":
        return
    
    if aof_dir:
        full_aof_path = os.path.join(aof_dir, appenddirname)
    else:
        full_aof_path = os.path.join(os.getcwd(), appenddirname)
    
    dir_already_exists = os.path.exists(full_aof_path)
    
    try:
        if not dir_already_exists:
            os.makedirs(full_aof_path)
    except Exception as e:
        print(f"Error creating AOF directory {full_aof_path}: {e}")
        return
    
    if not dir_already_exists:
        aof_filename = f"{appendfilename}.1.incr.aof"
        aof_file_path = os.path.join(full_aof_path, aof_filename)
        try:
            with open(aof_file_path, 'w'):
                pass
        except Exception as e:
            print(f"Error creating AOF file {aof_file_path}: {e}")
            return
        
        manifest_filename = f"{appendfilename}.manifest"
        manifest_file_path = os.path.join(full_aof_path, manifest_filename)
        try:
            manifest_content = f"file {aof_filename} seq 1 type i\n"
            with open(manifest_file_path, 'w') as f:
                f.write(manifest_content)
        except Exception as e:
            print(f"Error creating manifest file {manifest_file_path}: {e}")


def main():
    global server_role
    
    print("Logging starts here.")
    port = parse_arguments()
    create_aof_directory_and_files()
    replay_aof_file()

    if rdb_dir and rdb_dbfilename:
        rdb_file_path = os.path.join(rdb_dir, rdb_dbfilename)
        load_rdb_file(rdb_file_path)

    if replicaof_config is not None:
        master_thread = threading.Thread(
            target=connect_to_master,
            daemon=True
        )
        master_thread.start()

    metrics_thread = threading.Thread(
        target=run_metrics_server,
        args=(port,),
        daemon=True
    )
    metrics_thread.start()

    server_socket = socket.create_server(
        ("0.0.0.0", port),
        reuse_port=True
    )

    print(f"Redis server listening on 0.0.0.0:{port}")

    while True:
        conn, addr = server_socket.accept()
        client_thread = threading.Thread(
            target=handle_client,
            args=(conn, addr),
            daemon=True
        )
        client_thread.start()


if __name__ == "__main__":
    main()
