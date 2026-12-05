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
    # Build the RDB file manually
    rdb = bytearray()
    
    # Add header: "REDIS"
    rdb.extend(b'REDIS')
    
    # Add version: "0009"
    rdb.extend(b'0009')
    
    # Add EOF marker (0xFF)
    rdb.append(0xFF)
    
    # Add 8-byte CRC64 checksum (all zeros for minimal valid file)
    rdb.extend(bytes(8))
    
    return bytes(rdb)


def encode_rdb_file_response(rdb_binary):
    """
    Encode an RDB file response in RESP format.
    
    Format: $<length>\r\n<binary_contents>
    
    Note: This is NOT a standard RESP bulk string as it doesn't have \r\n at the end.
    """
    # Build the response: $<length>\r\n followed by the binary content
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
            # Array
            array_length = int(line[1:])
            i += 1
            for _ in range(array_length):
                # Skip empty lines
                while i < len(lines) and not lines[i]:
                    i += 1
                
                if i < len(lines) and lines[i].startswith('$'):
                    # Bulk string
                    bulk_length = int(lines[i][1:])
                    i += 1
                    # Skip empty lines
                    while i < len(lines) and not lines[i]:
                        i += 1
                    if i < len(lines):
                        result.append(lines[i])
                        i += 1
                elif i < len(lines) and lines[i].startswith('+'):
                    # Simple string
                    result.append(lines[i][1:])
                    i += 1
        elif line.startswith('$'):
            # Bulk string
            bulk_length = int(line[1:])
            i += 1
            if i < len(lines):
                result.append(lines[i])
                i += 1
        elif line.startswith('+'):
            # Simple string
            result.append(lines[i][1:])
            i += 1
        else:
            i += 1
    
    return result


def parse_multiple_resp_arrays(data):
    """
    Parse multiple RESP arrays from a single data chunk.
    
    This function handles cases where multiple RESP arrays are present in a single
    TCP segment. For example:
    *3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$1\r\n1\r\n*3\r\n$3\r\nSET\r\n$3\r\nbar\r\n$1\r\n2\r\n
    
    Returns a list of command arrays.
    """
    commands = []
    data_str = data.decode('utf-8', errors='ignore')
    lines = data_str.split('\r\n')
    
    i = 0
    while i < len(lines):
        line = lines[i]
        
        # Skip empty lines
        if not line:
            i += 1
            continue
        
        # Look for array start
        if line.startswith('*'):
            array_length = int(line[1:])
            i += 1
            
            command = []
            for _ in range(array_length):
                # Skip empty lines
                while i < len(lines) and not lines[i]:
                    i += 1
                
                if i < len(lines) and lines[i].startswith('$'):
                    # Bulk string
                    bulk_length = int(lines[i][1:])
                    i += 1
                    # Skip empty lines
                    while i < len(lines) and not lines[i]:
                        i += 1
                    if i < len(lines):
                        command.append(lines[i])
                        i += 1
                elif i < len(lines) and lines[i].startswith('+'):
                    # Simple string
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
        # Convert to string first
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
    Each element in nested_elements should be a list.
    
    For XRANGE response, each element should be [entry_id, [k1, v1, k2, v2, ...]].
    The inner array should be properly encoded as an array, not a string.
    """
    if not nested_elements:
        return b"*0\r\n"
    
    response = b""
    response += f"*{len(nested_elements)}\r\n".encode('utf-8')
    
    for element_list in nested_elements:
        if isinstance(element_list, list):
            # Encode the inner array with 2 elements: [id, [kv_pairs]]
            # element_list[0] is the entry_id (string)
            # element_list[1] is the kv_list (list of strings)
            response += b"*2\r\n"  # Array with 2 elements
            
            # First element: entry_id (bulk string)
            response += encode_bulk_string(element_list[0])
            
            # Second element: kv_list (array of bulk strings)
            kv_array = element_list[1]
            response += f"*{len(kv_array)}\r\n".encode('utf-8')
            for kv_item in kv_array:
                response += encode_bulk_string(kv_item)
        else:
            # Fallback for non-list elements
            response += encode_bulk_string(str(element_list))
    
    return response


def encode_streams_response(streams_data):
    """
    Encode a streams response for XREAD.
    
    streams_data is a list of [stream_key, entries] pairs
    where entries is a list of [entry_id, [k1, v1, k2, v2, ...]] pairs.
    
    Format:
    *<number of streams>\r\n
      *2\r\n
        $<length>\r\n<stream_key>\r\n
        *<number of entries>\r\n
          *2\r\n
            $<length>\r\n<entry_id>\r\n
            *<number of kv pairs>\r\n
              $<length>\r\n<key>\r\n
              $<length>\r\n<value>\r\n
              ...
    """
    if not streams_data:
        return encode_null_array()
    
    response = b""
    response += f"*{len(streams_data)}\r\n".encode('utf-8')
    
    for stream_key, entries in streams_data:
        # Each stream is [stream_key, [entries]]
        response += b"*2\r\n"
        
        # First: stream key
        response += encode_bulk_string(stream_key)
        
        # Second: array of entries
        response += f"*{len(entries)}\r\n".encode('utf-8')
        for entry_id, kv_list in entries:
            # Each entry is [entry_id, [k1, v1, ...]]
            response += b"*2\r\n"
            
            # Entry ID
            response += encode_bulk_string(entry_id)
            
            # Key-value pairs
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
    
    response_obj can be:
    - bytes: raw RESP response
    - tuple: (type, data) where type is 'simple', 'integer', 'bulk', 'array', 'error', 'null'
    - string: treated as a bulk string
    - integer: treated as an integer response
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
    
    # Default fallback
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
    
    Write commands are those that modify the dataset, such as SET, DEL, INCR, etc.
    Read-only commands like GET, PING, ECHO are NOT write commands and should not be logged to AOF.
    
    Returns True if the command modifies data, False otherwise.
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
    
    The manifest is located at: <aof_dir>/<appenddirname>/<appendfilename>.manifest
    It contains entries like: file <filename> seq <number> type i
    
    We're looking for the entry with 'type i' (incremental).
    
    Returns:
    - The filename of the active incremental AOF file (e.g., "appendonly.aof.1.incr.aof")
    - None if the manifest doesn't exist or no incremental file is found
    """
    global aof_dir, appenddirname, appendfilename
    
    # Build path to manifest file
    if aof_dir:
        full_aof_path = os.path.join(aof_dir, appenddirname)
    else:
        full_aof_path = os.path.join(os.getcwd(), appenddirname)
    
    manifest_file_path = os.path.join(full_aof_path, f"{appendfilename}.manifest")
    
    try:
        with open(manifest_file_path, 'r') as f:
            for line in f:
                # Parse: file <filename> seq <number> type <type>
                parts = line.strip().split()
                if len(parts) >= 6 and parts[0] == "file" and parts[4] == "type":
                    file_type = parts[5]
                    if file_type == "i":  # Incremental type
                        filename = parts[1]
                        return filename
    except Exception as e:
        print(f"Error reading AOF manifest file: {e}")
    
    return None


def open_aof_file():
    """
    Open the active AOF file for appending.
    
    Returns the file handle, or None if the file cannot be opened.
    """
    global aof_dir, appenddirname, appendfilename, aof_file_handle
    
    # Get the active AOF filename from manifest
    aof_filename = get_active_aof_filename()
    
    if aof_filename is None:
        print("Error: No active AOF file found in manifest")
        return None
    
    # Build full path to AOF file
    if aof_dir:
        full_aof_path = os.path.join(aof_dir, appenddirname)
    else:
        full_aof_path = os.path.join(os.getcwd(), appenddirname)
    
    aof_file_path = os.path.join(full_aof_path, aof_filename)
    
    try:
        # Open in append mode
        file_handle = open(aof_file_path, 'ab')
        print(f"Opened AOF file for writing: {aof_file_path}")
        return file_handle
    except Exception as e:
        print(f"Error opening AOF file {aof_file_path}: {e}")
        return None


def append_command_to_aof(command_parts):
    """
    Append a write command to the AOF file in RESP format.
    
    Only write commands (those that modify data) are appended.
    Read-only commands like GET, PING, ECHO are NOT appended.
    
    The command is encoded as a RESP array and written to the file.
    If appendfsync is set to 'always', the file is flushed to disk.
    
    Args:
        command_parts: List of command parts (strings)
    
    Returns:
        True if successful, False otherwise
    """
    global aof_file_handle, appendonly, appendfsync, aof_file_lock
    
    # Only write if AOF is enabled
    if appendonly.lower() != "yes":
        return True
    
    # Check if this is a write command - only write commands should be logged
    if not command_parts:
        return True
    
    command = command_parts[0].upper()
    if not is_write_command(command):
        # This is a read command, don't append to AOF
        print(f"Skipping AOF append for non-modifying command: {command}")
        return True
    
    try:
        with aof_file_lock:
            # Open file if not already open
            if aof_file_handle is None:
                aof_file_handle = open_aof_file()
                if aof_file_handle is None:
                    return False
            
            # Encode the command as a RESP array
            command_encoded = encode_array(command_parts)
            
            # Write to file
            aof_file_handle.write(command_encoded)
            
            # Flush to disk if appendfsync is 'always'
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
    
    This function:
    1. Reads the manifest file at <aof_dir>/<appenddirname>/<appendfilename>.manifest
    2. Finds the entry with type 'i' (incremental file)
    3. Opens the AOF file and parses RESP-encoded commands
    4. Executes each command as if a client had sent it
    
    Returns:
    - The number of commands replayed if successful
    - 0 if AOF is not enabled or no AOF file found
    - Raises an exception if there's a critical error
    """
    global appendonly, aof_dir, appenddirname, appendfilename
    
    # Only replay if AOF is enabled
    if appendonly.lower() != "yes":
        print("AOF persistence is disabled, skipping AOF replay")
        return 0
    
    # Get the active AOF filename from manifest
    aof_filename = get_active_aof_filename()
    
    if aof_filename is None:
        print("No active AOF file found in manifest, skipping replay")
        return 0
    
    # Build full path to AOF file
    if aof_dir:
        full_aof_path = os.path.join(aof_dir, appenddirname)
    else:
        full_aof_path = os.path.join(os.getcwd(), appenddirname)
    
    aof_file_path = os.path.join(full_aof_path, aof_filename)
    
    # Check if AOF file exists
    if not os.path.exists(aof_file_path):
        print(f"AOF file not found: {aof_file_path}")
        return 0
    
    # Read the AOF file
    try:
        with open(aof_file_path, 'rb') as f:
            aof_data = f.read()
    except Exception as e:
        print(f"Error reading AOF file {aof_file_path}: {e}")
        return 0
    
    # If the file is empty, that's OK - just log and return
    if not aof_data:
        print(f"AOF file is empty: {aof_file_path}")
        return 0
    
    # Parse and execute RESP-encoded commands from the AOF file
    commands_replayed = 0
    
    try:
        # Parse all RESP commands from the data
        # We need to handle multiple commands in the file
        commands = parse_multiple_resp_arrays(aof_data)
        
        print(f"Found {len(commands)} commands in AOF file")
        
        # Execute each command
        for idx, command_parts in enumerate(commands):
            if not command_parts:
                continue
            
            command_name = command_parts[0].upper()
            print(f"Replaying command {idx + 1}: {command_name} {' '.join(command_parts[1:])}")
            
            # Execute the command (is_propagated=True means don't propagate or append to AOF again)
            # Actually, we should execute it normally to populate the store
            # but we don't need to send a response
            response = execute_command(command_parts, is_propagated=True)
            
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
    
    Sends the command as a RESP array to each replica over their replication connection.
    If a send fails, the replica connection is closed and removed from the registry.
    
    Updates the last_write_offset to track when this command was sent.
    """
    global last_write_offset
    
    command_encoded = encode_array(command_parts)
    
    with replicas_lock:
        # Make a copy of replica list to avoid holding the lock too long
        replica_list = list(replicas.items())
    
    # Send to each replica
    disconnected_replicas = []
    for replica_id, replica_socket in replica_list:
        try:
            replica_socket.sendall(command_encoded)
            print(f"Propagated command {command_parts[0]} to replica {replica_id}")
        except (socket.error, BrokenPipeError) as e:
            # Connection failed, mark for removal
            print(f"Failed to send command to replica {replica_id}: {e}")
            disconnected_replicas.append(replica_id)
    
    # Remove disconnected replicas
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
    
    # Update the last write offset to the length of the command we just sent
    with last_write_offset_lock:
        last_write_offset += len(command_encoded)
        print(f"Updated last_write_offset to {last_write_offset}")


def send_replconf_getack_to_replicas():
    """
    Send REPLCONF GETACK * to all connected replicas to get their current offsets.
    
    Returns immediately after sending; replicas will respond asynchronously.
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
    
    # Remove disconnected replicas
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
    
    For each subscribed client, sends a message in the format:
    *3\r\n
    $7\r\n
    message\r\n
    $<channel_len>\r\n
    <channel_name>\r\n
    $<message_len>\r\n
    <message_contents>\r\n
    
    Args:
        channel_name: The channel name (string)
        message_contents: The message to deliver (string)
    """
    # Build the message response
    message_response = b"*3\r\n"
    message_response += b"$7\r\nmessage\r\n"
    message_response += encode_bulk_string(channel_name)
    message_response += encode_bulk_string(message_contents)
    
    # Get the list of subscribed connection IDs for this channel
    with subscribers_lock:
        if channel_name not in subscribers:
            return  # No subscribers
        
        # Make a copy of subscriber list to avoid holding lock too long
        subscriber_list = list(subscribers[channel_name])
    
    # Send the message to each subscriber
    with connection_sockets_lock:
        for conn_id in subscriber_list:
            if conn_id in connection_sockets:
                try:
                    conn_socket = connection_sockets[conn_id]
                    conn_socket.sendall(message_response)
                    print(f"Delivered message to subscriber {conn_id} on channel {channel_name}")
                except (socket.error, BrokenPipeError) as e:
                    print(f"Failed to deliver message to subscriber {conn_id}: {e}")
                    # Note: We don't remove the connection here, it will be cleaned up when the connection closes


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
  # Clamp to [0, 1) so max_val maps cleanly to (1 << 26) - 1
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

  Returns (latitude, longitude) tuple.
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
    
    Args:
        lat1, lon1: Latitude and longitude of first point in degrees
        lat2, lon2: Latitude and longitude of second point in degrees
    
    Returns:
        Distance in meters
    """
    # Convert to radians
    lat1_rad = math.radians(lat1)
    lon1_rad = math.radians(lon1)
    lat2_rad = math.radians(lat2)
    lon2_rad = math.radians(lon2)
    
    # Haversine formula
    dlat = lat2_rad - lat1_rad
    dlon = lon2_rad - lon1_rad
    
    a = math.sin(dlat / 2.0) ** 2 + math.cos(lat1_rad) * math.cos(lat2_rad) * math.sin(dlon / 2.0) ** 2
    c = 2.0 * math.asin(math.sqrt(a))
    
    # Calculate distance
    distance = EARTH_RADIUS_M * c
    
    return distance


def convert_distance_unit(distance_meters, unit):
    """
    Convert distance from meters to the specified unit.
    
    Args:
        distance_meters: Distance in meters
        unit: Target unit ("m", "km", "ft", "mi")
    
    Returns:
        Distance in the specified unit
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
    
    Returns a tuple: (length_value, new_offset, special_type)
    where special_type is None for normal lengths, or a string indicating special encoding type
    (e.g., "int8", "int16", "int32", "compressed").
    """
    if offset >= len(data):
        return None, offset, None
    
    first_byte = data[offset]
    high_bits = (first_byte & 0xC0) >> 6
    low_6_bits = first_byte & 0x3F
    
    if high_bits == 0:
        # 00xxxxxx: 6-bit length
        return low_6_bits, offset + 1, None
    elif high_bits == 1:
        # 01xxxxxx: 14-bit length
        if offset + 1 >= len(data):
            return None, offset, None
        second_byte = data[offset + 1]
        length = ((low_6_bits << 8) | second_byte)
        return length, offset + 2, None
    elif high_bits == 2:
        # 10xxxxxx: 32-bit length (ignore low 6 bits)
        if offset + 4 >= len(data):
            return None, offset, None
        length = struct.unpack('>I', data[offset + 1:offset + 5])[0]
        return length, offset + 5, None
    elif high_bits == 3:
        # 11xxxxxx: special encoding
        encoding_type = low_6_bits
        if encoding_type == 0:
            # 8-bit integer
            return "int8", offset + 1, "int8"
        elif encoding_type == 1:
            # 16-bit integer
            return "int16", offset + 1, "int16"
        elif encoding_type == 2:
            # 32-bit integer
            return "int32", offset + 1, "int32"
        elif encoding_type == 3:
            # Compressed with LZF
            return "compressed", offset + 1, "compressed"
        else:
            # Unknown encoding
            return None, offset, None


def parse_rdb_string(data, offset):
    """
    Parse a string from RDB file data.
    
    Returns a tuple: (string_value, new_offset) or (None, offset) if invalid.
    """
    length, new_offset, encoding_type = parse_rdb_length_encoding(data, offset)
    
    if length is None:
        return None, offset
    
    if encoding_type == "int8":
        # 8-bit integer stored as string
        if new_offset >= len(data):
            return None, offset
        int_value = data[new_offset]
        return str(int_value), new_offset + 1
    elif encoding_type == "int16":
        # 16-bit integer stored as string (little-endian)
        if new_offset + 1 >= len(data):
            return None, offset
        int_value = struct.unpack('<H', data[new_offset:new_offset + 2])[0]
        return str(int_value), new_offset + 2
    elif encoding_type == "int32":
        # 32-bit integer stored as string (little-endian)
        if new_offset + 3 >= len(data):
            return None, offset
        int_value = struct.unpack('<I', data[new_offset:new_offset + 4])[0]
        return str(int_value), new_offset + 4
    elif encoding_type == "compressed":
        # LZF compressed string - not needed for this stage
        return None, offset
    elif isinstance(length, int):
        # Normal string
        if new_offset + length > len(data):
            return None, offset
        string_value = data[new_offset:new_offset + length].decode('utf-8', errors='replace')
        return string_value, new_offset + length
    
    return None, offset


def load_rdb_file(file_path):
    """
    Load an RDB file and populate the store with key-value pairs.
    
    Supports:
    - Header and version checking
    - Metadata section parsing
    - Database section with key-value pairs
    - Expiry times (seconds and milliseconds)
    - String values
    
    Returns True on success, False on failure.
    """
    global store, expiry_times
    
    if not os.path.exists(file_path):
        print(f"RDB file not found: {file_path}")
        return False
    
    try:
        with open(file_path, 'rb') as f:
            data = f.read()
        
        offset = 0
        
        # Parse header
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
        
        # Parse metadata section
        while offset < len(data):
            byte = data[offset]
            
            if byte == 0xFA:
                # Metadata subsection
                offset += 1
                
                # Parse metadata key
                meta_key, offset = parse_rdb_string(data, offset)
                if meta_key is None:
                    break
                
                # Parse metadata value
                meta_value, offset = parse_rdb_string(data, offset)
                if meta_value is None:
                    break
                
                print(f"Metadata: {meta_key} = {meta_value}")
            
            elif byte == 0xFE:
                # Database subsection
                offset += 1
                
                # Parse database index
                db_index, offset, _ = parse_rdb_length_encoding(data, offset)
                if db_index is None:
                    break
                
                print(f"Database index: {db_index}")
                
                # Parse hash table size info (optional)
                if offset < len(data) and data[offset] == 0xFB:
                    offset += 1
                    
                    # Parse hash table size
                    hash_table_size, offset, _ = parse_rdb_length_encoding(data, offset)
                    if hash_table_size is None:
                        break
                    
                    # Parse expires hash table size
                    expires_size, offset, _ = parse_rdb_length_encoding(data, offset)
                    if expires_size is None:
                        break
                    
                    print(f"Hash table size: {hash_table_size}, Expires size: {expires_size}")
                
                # Parse key-value pairs until next marker
                while offset < len(data):
                    byte = data[offset]
                    
                    if byte == 0xFF:
                        # End of file marker
                        print("Reached end of file marker")
                        return True
                    
                    elif byte == 0xFC:
                        # Expire time in milliseconds
                        offset += 1
                        if offset + 7 >= len(data):
                            break
                        expire_ms = struct.unpack('<Q', data[offset:offset + 8])[0]
                        offset += 8
                        
                        # Next byte is value type
                        if offset >= len(data):
                            break
                        value_type = data[offset]
                        offset += 1
                        
                        # Parse key
                        key, offset = parse_rdb_string(data, offset)
                        if key is None:
                            break
                        
                        # Parse value based on type
                        if value_type == 0:
                            # String type
                            value, offset = parse_rdb_string(data, offset)
                            if value is None:
                                break
                            
                            with store_lock:
                                store[key] = value
                                expiry_times[key] = expire_ms
                            
                            print(f"Loaded key '{key}' with value '{value}' (expires in {expire_ms}ms)")
                        else:
                            # Other types not supported yet
                            break
                    
                    elif byte == 0xFD:
                        # Expire time in seconds
                        offset += 1
                        if offset + 3 >= len(data):
                            break
                        expire_sec = struct.unpack('<I', data[offset:offset + 4])[0]
                        offset += 4
                        
                        expire_ms = expire_sec * 1000
                        
                        # Next byte is value type
                        if offset >= len(data):
                            break
                        value_type = data[offset]
                        offset += 1
                        
                        # Parse key
                        key, offset = parse_rdb_string(data, offset)
                        if key is None:
                            break
                        
                        # Parse value based on type
                        if value_type == 0:
                            # String type
                            value, offset = parse_rdb_string(data, offset)
                            if value is None:
                                break
                            
                            with store_lock:
                                store[key] = value
                                expiry_times[key] = expire_ms * 1000  # Convert to milliseconds (already multiplied by 1000 above)
                            
                            print(f"Loaded key '{key}' with value '{value}' (expires in {expire_sec}s)")
                        else:
                            # Other types not supported yet
                            break
                    
                    elif byte == 0xFA or byte == 0xFE or byte == 0xFF:
                        # Reached a new section marker, go back to outer loop
                        break
                    
                    else:
                        # Regular key-value pair without expiry
                        value_type = byte
                        offset += 1
                        
                        # Parse key
                        key, offset = parse_rdb_string(data, offset)
                        if key is None:
                            break
                        
                        # Parse value based on type
                        if value_type == 0:
                            # String type
                            value, offset = parse_rdb_string(data, offset)
                            if value is None:
                                break
                            
                            with store_lock:
                                store[key] = value
                                # Remove any existing expiry
                                expiry_times.pop(key, None)
                            
                            print(f"Loaded key '{key}' with value '{value}'")
                        else:
                            # Other types not supported yet
                            break
            
            elif byte == 0xFF:
                # End of file marker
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
    
    Valid ranges (per EPSG:3857/Web Mercator):
    - Longitude: -180° to +180° (inclusive)
    - Latitude: -85.05112878° to +85.05112878° (inclusive)
    
    Returns: (is_valid, invalid_type)
    where invalid_type is None if valid, or "longitude" or "latitude" if invalid.
    """
    # Check longitude bounds
    if longitude < GEOADD_LONGITUDE_MIN or longitude > GEOADD_LONGITUDE_MAX:
        return False, "longitude"
    
    # Check latitude bounds
    if latitude < GEOADD_LATITUDE_MIN or latitude > GEOADD_LATITUDE_MAX:
        return False, "latitude"
    
    return True, None


def execute_command(command_parts, is_propagated=False):
    """
    Execute a single command and return the response as a bytes object (raw RESP).
    
    Returns bytes suitable for sending directly to the client.
    
    Args:
        command_parts: List of command parts (strings)
        is_propagated: If True, this command came from master propagation and should not be responded to
    """
    global server_role, last_write_offset
    
    if not command_parts:
        return encode_error("ERR empty command")
    
    command = command_parts[0].upper()
    
    # Check if this is a write command and propagate if on master
    if server_role == "master" and is_write_command(command) and not is_propagated:
        # Propagate to replicas asynchronously
        propagate_command_to_replicas(command_parts)
        
        # Append to AOF file if enabled (only write commands are appended)
        append_command_to_aof(command_parts)
    
    if command == "PING":
        return b"+PONG\r\n"
    elif command == "ECHO":
        if len(command_parts) > 1:
            return encode_bulk_string(command_parts[1])
        else:
            return b"-ERR wrong number of arguments for 'echo' command\r\n"
    elif command == "SUBSCRIBE":
        # Handle SUBSCRIBE command
        if len(command_parts) < 2:
            return encode_error("ERR wrong number of arguments for 'subscribe' command")
        
        # For this stage, we handle one or more channels
        # The response format is:
        # *3\r\n
        # $9\r\nsubscribe\r\n
        # $<len>\r\n<channel_name>\r\n
        # :<subscription_count>\r\n
        
        channels = command_parts[1:]
        
        # Return the subscription confirmation responses
        # We need to combine multiple responses
        responses = []
        for channel in channels:
            response = b"*3\r\n"
            response += b"$9\r\nsubscribe\r\n"
            response += encode_bulk_string(channel)
            # The subscription count will be set when we handle this in the client handler
            responses.append(response)
        
        # Combine all responses
        combined_response = b""
        for i, response in enumerate(responses):
            combined_response += response
            # Subscription count is 1-based index + 1 (or the actual count per client)
            combined_response += encode_integer(i + 1)
        
        return combined_response
    elif command == "UNSUBSCRIBE":
        # Handle UNSUBSCRIBE command
        # This will be handled in handle_client since it needs per-connection state
        # This is just a placeholder - the real logic is in handle_client
        return b""
    elif command == "PUBLISH":
        # Handle PUBLISH command
        # PUBLISH channel_name message_contents
        # Response: (integer) number of clients subscribed to the channel
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'publish' command")
        
        channel_name = command_parts[1]
        message_contents = command_parts[2]
        
        # Count subscribers for this channel
        with subscribers_lock:
            # Count how many connection IDs are subscribed to this channel
            if channel_name in subscribers:
                subscriber_count = len(subscribers[channel_name])
            else:
                subscriber_count = 0
        
        # Deliver the message to all subscribed clients
        deliver_message_to_subscribers(channel_name, message_contents)
        
        # Return the number of subscribers as a RESP integer
        return encode_integer(subscriber_count)
    elif command == "KEYS":
        # KEYS command to return all keys matching a pattern
        # For this stage, we only support "*" pattern
        if len(command_parts) < 2:
            return encode_error("ERR wrong number of arguments for 'keys' command")
        
        pattern = command_parts[1]
        
        if pattern == "*":
            # Return all keys
            with store_lock:
                all_keys = list(store.keys())
            
            # Filter out expired keys
            valid_keys = []
            with store_lock:
                for key in all_keys:
                    if not is_key_expired(key):
                        valid_keys.append(key)
            
            return encode_array(valid_keys)
        else:
            # Other patterns not supported yet
            return encode_array([])
    elif command == "CONFIG":
        # CONFIG GET command
        if len(command_parts) < 2:
            return encode_error("ERR wrong number of arguments for 'config' command")
        
        subcommand = command_parts[1].upper()
        
        if subcommand == "GET":
            if len(command_parts) < 3:
                return encode_error("ERR wrong number of arguments for 'config|get' command")
            
            # Get the parameter name
            param_name = command_parts[2].lower()
            
            # Return the requested parameter value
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
                # Unknown parameter, return empty array
                return encode_array([])
        else:
            return encode_error("ERR Unknown subcommand or wrong number of arguments for 'config' command")
    elif command == "WAIT":
        # WAIT command implementation with support for propagated commands
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'wait' command")
        
        try:
            numreplicas = int(command_parts[1])
            timeout = int(command_parts[2])
        except ValueError:
            return encode_error("ERR value is not an integer or out of range")
        
        # Get current number of connected replicas
        with replicas_lock:
            current_replicas_count = len(replicas)
        
        # If there are no replicas, return 0 immediately
        if current_replicas_count == 0:
            return encode_integer(0)
        
        # Check if there have been any write commands since last WAIT
        with last_write_offset_lock:
            has_pending_writes = last_write_offset > 0
        
        # If there are no pending writes (last_write_offset == 0), all replicas are in sync
        if not has_pending_writes:
            return encode_integer(current_replicas_count)
        
        # There are pending writes, we need to wait for replicas to acknowledge
        # Send REPLCONF GETACK * to all replicas
        send_replconf_getack_to_replicas()
        
        # Wait for replicas to acknowledge (up to timeout milliseconds)
        start_time = time.time()
        timeout_seconds = timeout / 1000.0
        
        while True:
            # Check how many replicas have acknowledged the write offset
            with replica_acks_lock:
                with last_write_offset_lock:
                    acked_replicas = sum(1 for offset in replica_acks.values() 
                                       if offset >= last_write_offset)
            
            # If we have enough replicas acknowledged or timeout expired, return
            if acked_replicas >= numreplicas:
                return encode_integer(acked_replicas)
            
            elapsed_time = time.time() - start_time
            if elapsed_time >= timeout_seconds:
                # Timeout expired, return how many replicas acknowledged so far
                with replica_acks_lock:
                    with last_write_offset_lock:
                        acked_replicas = sum(1 for offset in replica_acks.values() 
                                           if offset >= last_write_offset)
                return encode_integer(acked_replicas)
            
            # Sleep a bit before checking again
            time.sleep(0.001)  # 1ms sleep to avoid busy waiting
    elif command == "REPLCONF":
        # As a master, we receive REPLCONF commands from replicas during handshake
        # As a replica, we also handle REPLCONF commands
        if len(command_parts) >= 3 and command_parts[1].upper() == "GETACK":
            # This is a REPLCONF GETACK request
            # Respond with REPLCONF ACK and the current replica offset
            with replica_offset_lock:
                current_offset = replica_offset
            return encode_array(["REPLCONF", "ACK", str(current_offset)])
        elif len(command_parts) >= 3 and command_parts[1].upper() == "ACK":
            # This is a REPLCONF ACK response from a replica (master receiving)
            # Extract the offset from the response
            try:
                replica_offset_value = int(command_parts[2])
                # We don't have the replica_id from this command, so we can't track it properly
                # In a real implementation, we'd track which replica this came from
                # For now, just track the offset
                print(f"Received REPLCONF ACK with offset {replica_offset_value}")
            except (ValueError, IndexError):
                pass
            # Return empty response or OK (no response needed for ACK)
            return b""
        else:
            # For other REPLCONF commands, just respond with +OK
            return b"+OK\r\n"
    elif command == "PSYNC":
        # Handle PSYNC command from replica
        # Expected format: PSYNC ? -1 (or other replication ID and offset)
        # Response: +FULLRESYNC <REPL_ID> 0\r\n followed by RDB file
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'psync' command")
        
        # For this stage, we respond with FULLRESYNC regardless of the arguments
        # In reality, we would use the provided replication ID and offset
        # Send FULLRESYNC response first
        response = f"+FULLRESYNC {master_replid} 0\r\n".encode('utf-8')
        
        # Then send the empty RDB file
        rdb_binary = get_empty_rdb_binary()
        rdb_response = encode_rdb_file_response(rdb_binary)
        
        # Combine both responses
        response += rdb_response
        
        return response
    elif command == "INFO":
        # INFO command with optional section argument
        section = "all"  # Default section
        
        if len(command_parts) > 1:
            section = command_parts[1].lower()
        
        if section == "replication":
            # Return replication section information
            info_response = f"role:{server_role}\r\nmaster_replid:{master_replid}\r\nmaster_repl_offset:{master_repl_offset}"
            return encode_bulk_string(info_response)
        else:
            # For now, only support replication section
            # Return empty for other sections or default to replication
            info_response = f"role:{server_role}\r\nmaster_replid:{master_replid}\r\nmaster_repl_offset:{master_repl_offset}"
            return encode_bulk_string(info_response)
    elif command == "WATCH":
        if len(command_parts) < 2:
            return b"-ERR wrong number of arguments for 'watch' command\r\n"
        
        # For this stage, we only need to parse and respond with +OK
        # In later stages, we'll implement the actual watch tracking
        return b"+OK\r\n"
    elif command == "UNWATCH":
        # UNWATCH takes no arguments and always returns +OK
        # The actual clearing of watched keys is handled in handle_client
        return b"+OK\r\n"
    elif command == "SET":
        if len(command_parts) < 3:
            return b"-ERR wrong number of arguments for 'set' command\r\n"
        
        key = command_parts[1]
        value = command_parts[2]
        expiry_ms = None
        
        # Parse optional arguments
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
        
        # Mark the key as dirty for all watching connections (but not for propagated commands)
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
        
        # Mark the key as dirty for all watching connections (but not for propagated commands)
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
        
        # Mark the key as dirty for all watching connections (but not for propagated commands)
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
        
        # Mark the key as dirty for all watching connections (but not for propagated commands)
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

        # Fast path: check if any key already has an element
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
        # ZADD key [NX|XX] [CH] score member [score member ...]
        # Returns the number of elements added
        if len(command_parts) < 4:
            return encode_error("ERR wrong number of arguments for 'zadd' command")
        
        key = command_parts[1]
        
        # Parse options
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
        
        # Parse score-member pairs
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
        
        # Initialize the sorted set if it doesn't exist
        with store_lock:
            if is_key_expired(key):
                store[key] = {}
            
            if key not in store:
                store[key] = {}
            
            zset = store[key]
            
            # Validate it's a sorted set (a dict with score->member mappings)
            if not isinstance(zset, dict) or "_zset" in zset:
                # It's already a proper zset (has _zset marker) or needs initialization
                pass
            elif len(zset) > 0 and not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            # Mark this as a sorted set by using a dict
            added_count = 0
            updated_count = 0
            
            for score, member in pairs:
                member_exists = member in zset
                
                if nx_xx_flag == "NX" and member_exists:
                    # NX: only add new elements
                    continue
                elif nx_xx_flag == "XX" and not member_exists:
                    # XX: only update existing elements
                    continue
                
                if member_exists:
                    # Update existing member
                    old_score = zset[member]
                    if old_score != score:
                        updated_count += 1
                        zset[member] = score
                else:
                    # Add new member
                    added_count += 1
                    zset[member] = score
        
        # Mark the key as dirty for all watching connections (but not for propagated commands)
        if not is_propagated:
            mark_key_dirty(key)
        
        # Return the number of elements added (or changed if CH flag is set)
        if ch_flag:
            return encode_integer(added_count + updated_count)
        else:
            return encode_integer(added_count)
    elif command == "ZREM":
        # ZREM key member [member ...]
        # Returns the number of elements removed from the sorted set
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'zrem' command")
        
        key = command_parts[1]
        members_to_remove = command_parts[2:]
        
        with store_lock:
            if is_key_expired(key):
                # Key has expired, treat as non-existent
                return encode_integer(0)
            
            if key not in store:
                # Key doesn't exist
                return encode_integer(0)
            
            zset = store[key]
            
            # Validate it's a sorted set
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            # Remove each member and count how many were actually removed
            removed_count = 0
            for member in members_to_remove:
                if member in zset:
                    del zset[member]
                    removed_count += 1
        
        # Mark the key as dirty for all watching connections (but not for propagated commands)
        if not is_propagated:
            mark_key_dirty(key)
        
        # Return the number of members removed
        return encode_integer(removed_count)
    elif command == "ZCARD":
        # ZCARD key
        # Returns the number of elements in the sorted set
        if len(command_parts) < 2:
            return encode_error("ERR wrong number of arguments for 'zcard' command")
        
        key = command_parts[1]
        
        with store_lock:
            if is_key_expired(key):
                # Key has expired, treat as non-existent
                return encode_integer(0)
            
            if key not in store:
                # Key doesn't exist
                return encode_integer(0)
            
            zset = store[key]
            
            # Validate it's a sorted set
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            # Return the number of members in the sorted set
            return encode_integer(len(zset))
    elif command == "ZRANK":
        # ZRANK key member
        # Returns the 0-based rank of the member in the sorted set ordered by increasing score
        # If members have the same score, they are ordered lexicographically
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'zrank' command")
        
        key = command_parts[1]
        member = command_parts[2]
        
        with store_lock:
            if is_key_expired(key):
                # Key has expired, treat as non-existent
                return encode_null_bulk_string()
            
            if key not in store:
                # Key doesn't exist
                return encode_null_bulk_string()
            
            zset = store[key]
            
            # Validate it's a sorted set
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            # Check if the member exists in the sorted set
            if member not in zset:
                return encode_null_bulk_string()
            
            # Get the score of the member
            member_score = zset[member]
            
            # Build a list of (score, member) pairs and sort by score, then by member name
            members_with_scores = [(score, m) for m, score in zset.items()]
            members_with_scores.sort(key=lambda x: (x[0], x[1]))
            
            # Find the rank (0-based index) of the member
            for rank, (score, m) in enumerate(members_with_scores):
                if m == member:
                    return encode_integer(rank)
            
            # Should never reach here if member exists in the set
            return encode_null_bulk_string()
    elif command == "ZRANGE":
        # ZRANGE key start stop [BYSCORE | BYLEX] [REV] [LIMIT offset count] [WITHSCORES]
        # For this stage, we only support: ZRANGE key start stop [WITHSCORES]
        if len(command_parts) < 4:
            return encode_error("ERR wrong number of arguments for 'zrange' command")
        
        key = command_parts[1]
        
        try:
            start = int(command_parts[2])
            stop = int(command_parts[3])
        except ValueError:
            return encode_error("ERR value is not an integer or out of range")
        
        # Check for optional WITHSCORES argument
        withscores = False
        if len(command_parts) > 4:
            if command_parts[4].upper() == "WITHSCORES":
                withscores = True
        
        with store_lock:
            if is_key_expired(key):
                # Key has expired
                return encode_array([])
            
            if key not in store:
                # Key doesn't exist
                return encode_array([])
            
            zset = store[key]
            
            # Validate it's a sorted set
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            # Build a list of (score, member) pairs and sort by score, then by member name
            members_with_scores = [(score, m) for m, score in zset.items()]
            members_with_scores.sort(key=lambda x: (x[0], x[1]))
            
            # Handle negative indices
            zset_length = len(members_with_scores)
            start = normalize_index(start, zset_length)
            stop = normalize_index(stop, zset_length)
            
            # Check if start is out of range or start > stop
            if start >= zset_length or start > stop:
                return encode_array([])
            
            # Adjust stop if it's beyond the end
            if stop >= zset_length:
                stop = zset_length - 1
            
            # Get the members in range
            result = []
            for idx in range(start, stop + 1):
                score, member = members_with_scores[idx]
                result.append(member)
                if withscores:
                    # Convert score to string for RESP encoding
                    result.append(str(int(score) if score == int(score) else score))
            
            return encode_array(result)
    elif command == "ZSCORE":
        # ZSCORE key member
        # Returns the score of the member in the sorted set
        # If the member or key doesn't exist, returns nil (null bulk string)
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'zscore' command")
        
        key = command_parts[1]
        member = command_parts[2]
        
        with store_lock:
            if is_key_expired(key):
                # Key has expired, treat as non-existent
                return encode_null_bulk_string()
            
            if key not in store:
                # Key doesn't exist
                return encode_null_bulk_string()
            
            zset = store[key]
            
            # Validate it's a sorted set
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            # Check if the member exists in the sorted set
            if member not in zset:
                return encode_null_bulk_string()
            
            # Get the score of the member
            score = zset[member]
            
            # Return the score as a bulk string
            # If it's a whole number (from geohashing), format without decimal point
            if score == int(score):
                return encode_bulk_string(str(int(score)))
            else:
                return encode_bulk_string(str(score))
    elif command == "GEOADD":
        # GEOADD key longitude latitude member [longitude latitude member ...]
        # Returns the number of elements added to the sorted set
        if len(command_parts) < 5:
            return encode_error("ERR wrong number of arguments for 'geoadd' command")
        
        key = command_parts[1]
        
        # Parse longitude, latitude, member triples
        args = command_parts[2:]
        if len(args) % 3 != 0:
            return encode_error("ERR syntax error")
        
        # Validate all coordinates before making any changes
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
            
            # Validate coordinate ranges
            is_valid, invalid_type = validate_geoadd_coordinates(longitude, latitude)
            if not is_valid:
                # Format error message based on which coordinate is invalid
                if invalid_type == "longitude":
                    return encode_error(f"ERR invalid longitude,latitude pair {longitude},{latitude}")
                elif invalid_type == "latitude":
                    return encode_error(f"ERR invalid longitude,latitude pair {longitude},{latitude}")
            
            # Calculate the geohash score for this location
            geohash_score = geohash_encode(latitude, longitude)
            locations.append((member, geohash_score))
        
        # Initialize the sorted set if it doesn't exist
        with store_lock:
            if is_key_expired(key):
                store[key] = {}
            
            if key not in store:
                store[key] = {}
            
            zset = store[key]
            
            # Validate it's a dict (sorted set)
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            # Count how many locations were added
            added_count = 0
            for member, geohash_score in locations:
                # Check if member already exists
                if member not in zset:
                    added_count += 1
                
                # Store the location in the sorted set with the calculated geohash score
                zset[member] = geohash_score
        
        # Mark the key as dirty for all watching connections (but not for propagated commands)
        if not is_propagated:
            mark_key_dirty(key)
        
        # Return the number of locations added
        return encode_integer(added_count)
    elif command == "GEOPOS":
        # GEOPOS key member [member ...]
        # Returns the longitude and latitude of each location
        # For non-existent members, returns nil
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'geopos' command")
        
        key = command_parts[1]
        members = command_parts[2:]
        
        with store_lock:
            # Check if key has expired
            if is_key_expired(key):
                # Key has expired, all members return nil
                result = b"*" + str(len(members)).encode() + b"\r\n"
                for _ in members:
                    result += encode_null_array()
                return result
            
            # Check if key exists
            if key not in store:
                # Key doesn't exist, all members return nil
                result = b"*" + str(len(members)).encode() + b"\r\n"
                for _ in members:
                    result += encode_null_array()
                return result
            
            zset = store[key]
            
            # Validate it's a sorted set
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            # Build response array
            response = b"*" + str(len(members)).encode() + b"\r\n"
            
            for member in members:
                if member in zset:
                    # Member exists, return its longitude and latitude
                    score = zset[member]
                    latitude, longitude = geohash_decode(score)
                    
                    # Format as a nested array [longitude, latitude]
                    response += b"*2\r\n"
                    response += encode_bulk_string(str(longitude))
                    response += encode_bulk_string(str(latitude))
                else:
                    # Member doesn't exist, return null array
                    response += encode_null_array()
            
            return response
    elif command == "GEODIST":
        # GEODIST key member1 member2 [m|km|ft|mi]
        # Returns the distance between two members of a geo key
        if len(command_parts) < 4:
            return encode_error("ERR wrong number of arguments for 'geodist' command")
        
        key = command_parts[1]
        member1 = command_parts[2]
        member2 = command_parts[3]
        
        # Parse optional unit argument (default is meters)
        unit = "m"
        if len(command_parts) > 4:
            unit = command_parts[4].lower()
        
        # Validate unit
        valid_units = {"m", "km", "ft", "mi"}
        if unit not in valid_units:
            return encode_error("ERR unsupported unit provided. please use M, KM, FT, MI")
        
        with store_lock:
            # Check if key has expired
            if is_key_expired(key):
                # Key has expired
                return encode_null_bulk_string()
            
            # Check if key exists
            if key not in store:
                # Key doesn't exist
                return encode_null_bulk_string()
            
            zset = store[key]
            
            # Validate it's a sorted set
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            # Check if both members exist
            if member1 not in zset or member2 not in zset:
                # At least one member doesn't exist
                return encode_null_bulk_string()
            
            # Get the geohash scores for both members
            score1 = zset[member1]
            score2 = zset[member2]
            
            # Decode the geohash scores to get latitude and longitude
            lat1, lon1 = geohash_decode(score1)
            lat2, lon2 = geohash_decode(score2)
            
            # Calculate the distance using Haversine formula
            distance_meters = haversine_distance(lat1, lon1, lat2, lon2)
            
            # Convert to the requested unit
            distance = convert_distance_unit(distance_meters, unit)
            
            # Return the distance as a bulk string
            # Format with sufficient precision
            return encode_bulk_string(str(distance))
    elif command == "GEOSEARCH":
        # GEOSEARCH key FROMLONLAT longitude latitude BYRADIUS radius unit
        # Returns locations within the specified radius
        if len(command_parts) < 8:
            return encode_error("ERR wrong number of arguments for 'geosearch' command")
        
        key = command_parts[1]
        
        # Parse FROMLONLAT
        if command_parts[2].upper() != "FROMLONLAT":
            return encode_error("ERR syntax error")
        
        try:
            search_lon = float(command_parts[3])
            search_lat = float(command_parts[4])
        except (ValueError, IndexError):
            return encode_error("ERR valid longitude,latitude expected")
        
        # Parse BYRADIUS
        if command_parts[5].upper() != "BYRADIUS":
            return encode_error("ERR syntax error")
        
        try:
            radius_value = float(command_parts[6])
            radius_unit = command_parts[7].lower()
        except (ValueError, IndexError):
            return encode_error("ERR syntax error")
        
        # Validate radius unit
        valid_units = {"m", "km", "ft", "mi"}
        if radius_unit not in valid_units:
            return encode_error("ERR unsupported unit provided. please use M, KM, FT, MI")
        
        # Convert radius to meters
        if radius_unit == "m":
            radius_meters = radius_value
        elif radius_unit == "km":
            radius_meters = radius_value * 1000.0
        elif radius_unit == "ft":
            radius_meters = radius_value / 3.28084
        elif radius_unit == "mi":
            radius_meters = radius_value * 1609.34
        
        with store_lock:
            # Check if key has expired
            if is_key_expired(key):
                # Key has expired, return empty array
                return encode_array([])
            
            # Check if key exists
            if key not in store:
                # Key doesn't exist, return empty array
                return encode_array([])
            
            zset = store[key]
            
            # Validate it's a sorted set
            if not isinstance(zset, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            # Find all locations within the radius
            matching_locations = []
            
            for member, score in zset.items():
                # Decode the geohash score to get latitude and longitude
                member_lat, member_lon = geohash_decode(score)
                
                # Calculate distance from search point to this location
                distance = haversine_distance(search_lat, search_lon, member_lat, member_lon)
                
                # Check if within radius
                if distance <= radius_meters:
                    matching_locations.append(member)
            
            # Return the matching locations as a RESP array
            return encode_array(matching_locations)
    elif command == "XADD":
        if len(command_parts) < 4:
            return encode_error("ERR wrong number of arguments for 'xadd' command")
        
        key = command_parts[1]
        stream_id_str = command_parts[2]
        field_values = command_parts[3:]
        
        # Field-value pairs must be even
        if len(field_values) % 2 != 0:
            return encode_error("ERR wrong number of arguments for 'xadd' command")
        
        with store_lock:
            # Initialize stream if it doesn't exist
            if key not in store:
                store[key] = {
                    "_stream_entries": [],  # List of (entry_id, kv_dict)
                    "_last_id": None
                }
            
            stream_obj = store[key]
            
            # Validate it's actually a stream
            if not isinstance(stream_obj, dict) or "_stream_entries" not in stream_obj:
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            # Get the last ID for validation
            last_id_str = stream_obj.get("_last_id")
            
            # Validate and generate the final stream ID
            is_valid, error_msg, final_id = is_stream_id_valid(stream_id_str, last_id_str)
            
            if not is_valid:
                return encode_error(error_msg)
            
            # Build the kv dictionary from pairs
            kv_dict = {}
            for i in range(0, len(field_values), 2):
                field = field_values[i]
                value = field_values[i + 1]
                kv_dict[field] = value
            
            # Add entry to stream
            stream_obj["_stream_entries"].append((final_id, kv_dict))
            stream_obj["_last_id"] = final_id
            
            # Notify any blocked XREAD clients
            notify_blocked_streams(key)
        
        # Mark the key as dirty for all watching connections (but not for propagated commands)
        if not is_propagated:
            mark_key_dirty(key)
        
        return encode_bulk_string(final_id)
    elif command == "XRANGE":
        if len(command_parts) < 4:
            return encode_error("ERR wrong number of arguments for 'xrange' command")
        
        key = command_parts[1]
        start_str = command_parts[2]
        end_str = command_parts[3]
        
        # Parse optional COUNT argument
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
            
            # Parse start and end IDs
            try:
                # For start: "-" means minimum (0-0), explicit IDs or partial times
                if start_str == "-":
                    start_ms, start_seq = 0, 0
                else:
                    start_ms, start_seq = parse_range_id(start_str)
                    if start_seq is None:
                        # Partial range, default to 0 for start
                        start_seq = 0
                
                # For end: "+" means maximum
                if end_str == "+":
                    end_ms, end_seq = 2**63 - 1, 2**63 - 1
                else:
                    end_ms, end_seq = parse_range_id(end_str)
                    if end_seq is None:
                        # Partial range, default to max for end
                        end_seq = 2**63 - 1
            except ValueError:
                return encode_error("ERR invalid range")
            
            # Filter entries in range
            result = []
            for entry_id, kv_dict in entries:
                entry_ms, entry_seq = parse_stream_id(entry_id)
                
                # Check if entry is within range (inclusive)
                if compare_stream_ids(entry_ms, entry_seq, start_ms, start_seq) >= 0 and \
                   compare_stream_ids(entry_ms, entry_seq, end_ms, end_seq) <= 0:
                    # Build the kv array [field1, value1, field2, value2, ...]
                    kv_array = []
                    for field, value in kv_dict.items():
                        kv_array.append(field)
                        kv_array.append(value)
                    
                    result.append([entry_id, kv_array])
            
            # Apply COUNT limit if specified
            if count is not None and count > 0:
                result = result[:count]
            
            return encode_nested_array(result)
    elif command == "XREAD":
        # XREAD [COUNT count] [BLOCK milliseconds] STREAMS key [key ...] id [id ...]
        upper_parts = [part.upper() for part in command_parts]

        # Find where "STREAMS" keyword is (case-insensitive)
        try:
            streams_idx = upper_parts.index("STREAMS")
        except ValueError:
            return encode_error("ERR syntax error")
        
        # Parse options before STREAMS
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
        
        # Parse streams and IDs
        stream_keys = []
        stream_ids = []
        
        args_after_streams = command_parts[streams_idx + 1:]
        num_args = len(args_after_streams)
        
        # Split into two equal parts: keys and IDs
        if num_args % 2 != 0:
            return encode_error("ERR syntax error")
        
        num_streams = num_args // 2
        stream_keys = args_after_streams[:num_streams]
        stream_ids = args_after_streams[num_streams:]
        
        # Store the last entry count for each stream before blocking
        with store_lock:
            initial_state = {}
            for stream_key in stream_keys:
                if stream_key in store:
                    stream_obj = store[stream_key]
                    if isinstance(stream_obj, dict) and "_stream_entries" in stream_obj:
                        # For $ marker: store the number of entries so we can return only new ones
                        initial_state[stream_key] = len(stream_obj["_stream_entries"])
                    else:
                        initial_state[stream_key] = 0
                else:
                    initial_state[stream_key] = 0
        
        # First attempt to read from streams (without blocking)
        with store_lock:
            result = []
            has_data = False
            
            for stream_key, stream_id_str in zip(stream_keys, stream_ids):
                if stream_id_str == "$":
                    # $ means "entries that arrive after this point"
                    # So we don't return any data now, we'll block and wait for new entries
                    continue
                
                if stream_key not in store:
                    # Stream doesn't exist yet
                    continue
                
                stream_obj = store[stream_key]
                if not isinstance(stream_obj, dict) or "_stream_entries" not in stream_obj:
                    return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
                
                entries = stream_obj["_stream_entries"]
                
                # Parse the ID and get matching entries
                matching_entries = get_stream_entries_after_id(entries, stream_id_str)
                
                # Apply COUNT limit
                if count is not None and count > 0:
                    matching_entries = matching_entries[:count]
                
                if matching_entries:
                    result.append([stream_key, matching_entries])
                    has_data = True
        
        # If we have results and no $ markers, return them immediately
        if has_data and "$" not in stream_ids:
            return encode_streams_response(result)
        
        # If BLOCK is specified, we should block (either no initial data or $ marker present)
        if block_ms is not None:
            # Block and wait for new data
            event = threading.Event()
            conn_id = id(threading.current_thread())
            context = {
                'stream_keys': stream_keys,
                'stream_ids': stream_ids,
                'count': count,
                'initial_state': initial_state,
                'event': event
            }
            
            # Register this client as blocked on these streams
            with blocked_streams_lock:
                for stream_key in stream_keys:
                    if stream_key not in blocked_streams:
                        blocked_streams[stream_key] = []
                    blocked_streams[stream_key].append((conn_id, context))
            
            # Wait for event or timeout
            event.wait(timeout=block_ms / 1000.0 if block_ms > 0 else None)
            
            # Clean up
            with blocked_streams_lock:
                for stream_key in stream_keys:
                    if stream_key in blocked_streams:
                        blocked_streams[stream_key] = [(c, ctx) for c, ctx in blocked_streams[stream_key] if c != conn_id]
                        if not blocked_streams[stream_key]:
                            del blocked_streams[stream_key]
            
            # Try to read again after unblocking
            with store_lock:
                result = []
                
                for stream_key, stream_id_str in zip(stream_keys, stream_ids):
                    if stream_key not in store:
                        continue
                    
                    stream_obj = store[stream_key]
                    if not isinstance(stream_obj, dict) or "_stream_entries" not in stream_obj:
                        return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
                    
                    entries = stream_obj["_stream_entries"]
                    
                    # For $ marker: get entries that were added after blocking started
                    if stream_id_str == "$":
                        # Return entries that were added while we were blocked
                        initial_count = initial_state.get(stream_key, 0)
                        matching_entries = []
                        for idx, (entry_id, kv_dict) in enumerate(entries):
                            if idx >= initial_count:
                                # This entry was added while we were blocked
                                kv_array = []
                                for field, value in kv_dict.items():
                                    kv_array.append(field)
                                    kv_array.append(value)
                                matching_entries.append([entry_id, kv_array])
                    else:
                        # Get matching entries
                        matching_entries = get_stream_entries_after_id(entries, stream_id_str)
                    
                    # Apply COUNT limit
                    if count is not None and count > 0:
                        matching_entries = matching_entries[:count]
                    
                    if matching_entries:
                        result.append([stream_key, matching_entries])
            
            if result:
                return encode_streams_response(result)
            else:
                # Even after blocking, if no data, return null array
                return encode_null_array()
        
        # No results and no blocking requested
        if result:
            return encode_streams_response(result)
        else:
            return encode_null_array()
    elif command == "SETBIT":
        # SETBIT key offset value
        # Sets the bit at offset to value (0 or 1)
        # Returns the original bit value at that offset
        if len(command_parts) < 4:
            return encode_error("ERR wrong number of arguments for 'setbit' command")
        
        key = command_parts[1]
        
        try:
            offset = int(command_parts[2])
            value = int(command_parts[3])
        except ValueError:
            return encode_error("ERR value is not an integer or out of range")
        
        # Validate offset and value
        if offset < 0:
            return encode_error("ERR bit offset is not an integer or out of range")
        
        if value not in (0, 1):
            return encode_error("ERR bit is not an integer or out of range")
        
        # Maximum offset is 512MB * 8 bits = 4294967295 bits
        # For this stage, we'll use a reasonable limit
        if offset > 536870911:  # 512MB in bits
            return encode_error("ERR bit offset is not an integer or out of range")
        
        with store_lock:
            # Check if key has expired
            if is_key_expired(key):
                bitmap_bytes = bytearray()
            else:
                # Get the existing bitmap (as bytes if stored as bytes object)
                if key in store:
                    existing = store[key]
                    if isinstance(existing, bytes):
                        bitmap_bytes = bytearray(existing)
                    else:
                        # Not bytes, error
                        return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
                else:
                    bitmap_bytes = bytearray()
            
            # Calculate which byte contains this bit
            byte_offset = offset // 8
            bit_offset = 7 - (offset % 8)  # Redis numbers bits from left to right (MSB first)
            
            # Extend bitmap if necessary
            if byte_offset >= len(bitmap_bytes):
                # Pad with zeros
                bitmap_bytes.extend(bytearray(byte_offset + 1 - len(bitmap_bytes)))
            
            # Get the old bit value
            old_byte = bitmap_bytes[byte_offset]
            old_bit = (old_byte >> bit_offset) & 1
            
            # Set the new bit value
            if value == 1:
                # Set the bit to 1
                bitmap_bytes[byte_offset] |= (1 << bit_offset)
            else:
                # Set the bit to 0
                bitmap_bytes[byte_offset] &= ~(1 << bit_offset)
            
            # Store the bitmap back as bytes
            store[key] = bytes(bitmap_bytes)
            # Remove any expiry since this is a modification
            expiry_times.pop(key, None)
        
        # Mark the key as dirty for all watching connections
        if not is_propagated:
            mark_key_dirty(key)
        
        # Return the old bit value
        return encode_integer(old_bit)
    elif command == "GETBIT":
        # GETBIT key offset
        # Returns the bit stored at the given offset in a bitmap
        # If the key does not exist or offset is beyond the bitmap, returns 0
        if len(command_parts) < 3:
            return encode_error("ERR wrong number of arguments for 'getbit' command")
        
        key = command_parts[1]
        
        try:
            offset = int(command_parts[2])
        except ValueError:
            return encode_error("ERR value is not an integer or out of range")
        
        # Validate offset
        if offset < 0:
            return encode_error("ERR bit offset is not an integer or out of range")
        
        # Maximum offset is 512MB * 8 bits = 4294967295 bits
        # For this stage, we'll use a reasonable limit
        if offset > 536870911:  # 512MB in bits
            return encode_error("ERR bit offset is not an integer or out of range")
        
        with store_lock:
            # Check if key has expired
            if is_key_expired(key):
                # Key doesn't exist, return 0
                return encode_integer(0)
            
            # Get the existing bitmap (as bytes if stored as bytes object)
            if key not in store:
                # Key doesn't exist, return 0
                return encode_integer(0)
            
            existing = store[key]
            if isinstance(existing, bytes):
              bitmap_bytes = bytearray(existing)
            elif isinstance(existing, str):
              bitmap_bytes = bytearray(existing.encode("utf-8"))
            else:
              return encode_error(
                  "WRONGTYPE Operation against a key holding the wrong kind of"
                  " value"
              )
            
            # Calculate which byte contains this bit
            byte_offset = offset // 8
            bit_offset = 7 - (offset % 8)  # Redis numbers bits from left to right (MSB first)
            
            # Check if offset is beyond the bitmap
            if byte_offset >= len(bitmap_bytes):
                # Offset is beyond bitmap, return 0
                return encode_integer(0)
            
            # Get the bit value
            byte_val = bitmap_bytes[byte_offset]
            bit_val = (byte_val >> bit_offset) & 1
            
            # Return the bit value
            return encode_integer(bit_val)
    elif command == "BITCOUNT":
        # BITCOUNT key [start end]
        # Returns the number of set bits (1s) in a bitmap
        # Optional start and end parameters specify a byte range (like GETRANGE)
        if len(command_parts) < 2:
            return encode_error("ERR wrong number of arguments for 'bitcount' command")
        
        key = command_parts[1]
        start = None
        end = None
        
        # Parse optional start and end parameters
        if len(command_parts) >= 4:
            try:
                start = int(command_parts[2])
                end = int(command_parts[3])
            except ValueError:
                return encode_error("ERR value is not an integer or out of range")
        
        with store_lock:
            # Check if key has expired
            if is_key_expired(key):
                # Key doesn't exist, return 0
                return encode_integer(0)
            
            # Get the existing bitmap (as bytes if stored as bytes object)
            if key not in store:
                # Key doesn't exist, return 0
                return encode_integer(0)
            
            existing = store[key]
            if isinstance(existing, bytes):
                bitmap_bytes = bytearray(existing)
            else:
                # Not bytes, error
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            
            # If no start/end specified, count all bits
            if start is None:
                bytes_to_count = bitmap_bytes
            else:
                # Handle negative indices (like Python list slicing)
                length = len(bitmap_bytes)
                if start < 0:
                    start = max(0, length + start)
                if end < 0:
                    end = max(0, length + end)
                
                # Clamp to valid range
                start = max(0, min(start, length))
                end = max(0, min(end, length))
                
                # Extract the byte range (inclusive on both ends)
                if start > end:
                    bytes_to_count = bytearray()
                else:
                    bytes_to_count = bitmap_bytes[start:end + 1]
            
            # Count the number of set bits
            bit_count = 0
            for byte in bytes_to_count:
                # Count bits in this byte using Brian Kernighan's algorithm
                while byte:
                    byte &= byte - 1  # Remove the rightmost set bit
                    bit_count += 1
            
            return encode_integer(bit_count)
    elif command == "STRLEN":
        # STRLEN key
        # Returns the length of the string stored at key in bytes
        # If the key does not exist, returns 0
        if len(command_parts) < 2:
            return encode_error("ERR wrong number of arguments for 'strlen' command")
        
        key = command_parts[1]
        
        with store_lock:
            # Check if key has expired
            if is_key_expired(key):
                # Key doesn't exist, return 0
                return encode_integer(0)
            
            # Get the value
            if key not in store:
                # Key doesn't exist, return 0
                return encode_integer(0)
            
            value = store[key]
            
            if isinstance(value, bytes):
                # For bytes, return the length directly
                return encode_integer(len(value))
            elif isinstance(value, str):
                # For strings, return the length in bytes when encoded as UTF-8
                byte_length = len(value.encode('utf-8'))
                return encode_integer(byte_length)
            else:
                # Not a string, error
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
    elif command == "BITOP":
        # BITOP AND/OR/XOR/NOT destination key [key ...]
        # Performs bitwise operation on bitmaps and stores result at destination
        # For this stage, we support BITOP AND with two or more source keys
        if len(command_parts) < 4:
            return encode_error("ERR wrong number of arguments for 'bitop' command")
        
        operation = command_parts[1].upper()
        dest_key = command_parts[2]
        source_keys = command_parts[3:]
        
        # Validate operation
        if operation not in ("AND", "OR", "XOR", "NOT"):
            return encode_error("ERR syntax error")
        
        if operation == "NOT":
            # NOT operation takes exactly one source key
            if len(source_keys) != 1:
                return encode_error("ERR BITOP NOT takes exactly 1 source key")
        elif len(source_keys) < 1:
            return encode_error("ERR at least 1 source key is needed for BITOP")
        
        with store_lock:
            # Collect all source bitmaps
            source_bitmaps = []
            max_len = 0
            
            for src_key in source_keys:
                # Check if key has expired
                if is_key_expired(src_key):
                    # Treat as empty bitmap (all zeros)
                    bitmap_bytes = bytearray()
                else:
                    # Get the bitmap
                    if src_key not in store:
                        # Non-existent key treated as all zeros
                        bitmap_bytes = bytearray()
                    else:
                        existing = store[src_key]
                        if isinstance(existing, bytes):
                            bitmap_bytes = bytearray(existing)
                        else:
                            # Not bytes, error
                            return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
                
                source_bitmaps.append(bitmap_bytes)
                max_len = max(max_len, len(bitmap_bytes))
            
            # Pad all bitmaps to the same length with zeros
            for i in range(len(source_bitmaps)):
                if len(source_bitmaps[i]) < max_len:
                    source_bitmaps[i].extend(bytearray(max_len - len(source_bitmaps[i])))
            
            # Perform the BITOP operation
            if operation == "AND":
                # Initialize result with all 1s (0xFF for each byte)
                result_bitmap = bytearray([0xFF] * max_len) if max_len > 0 else bytearray()
                
                # AND each source bitmap with the result
                for src_bitmap in source_bitmaps:
                    for i in range(max_len):
                        result_bitmap[i] &= src_bitmap[i]
            
            elif operation == "OR":
                # Initialize result with all 0s
                result_bitmap = bytearray([0x00] * max_len) if max_len > 0 else bytearray()
                
                # OR each source bitmap with the result
                for src_bitmap in source_bitmaps:
                    for i in range(max_len):
                        result_bitmap[i] |= src_bitmap[i]
            
            elif operation == "XOR":
                # Initialize result with all 0s
                result_bitmap = bytearray([0x00] * max_len) if max_len > 0 else bytearray()
                
                # XOR each source bitmap with the result
                for src_bitmap in source_bitmaps:
                    for i in range(max_len):
                        result_bitmap[i] ^= src_bitmap[i]
            
            elif operation == "NOT":
                # NOT operation - bitwise complement of single source
                result_bitmap = bytearray()
                if len(source_bitmaps) > 0:
                    src_bitmap = source_bitmaps[0]
                    result_bitmap = bytearray([~byte & 0xFF for byte in src_bitmap])
            
            # Store the result at destination key as bytes
            store[dest_key] = bytes(result_bitmap)
            # Remove any expiry
            expiry_times.pop(dest_key, None)
            
            # Return the length of the resulting bitmap in bytes
            return encode_integer(len(result_bitmap))
    else:
        return encode_error("ERR unknown command")


def get_stream_entries_after_id(entries, stream_id_str):
    """
    Get entries from a stream that come after the specified ID.
    
    If stream_id_str is "$", returns empty list (entries that come after the last one).
    If stream_id_str is "-", returns all entries.
    Otherwise returns entries strictly after the specified ID.
    """
    if stream_id_str == "$":
        # $ means entries that arrive after this read is initiated
        # So return empty list - new entries will trigger blocking
        return []
    elif stream_id_str == "-":
        # - means all entries
        result = []
        for entry_id, kv_dict in entries:
            kv_array = []
            for field, value in kv_dict.items():
                kv_array.append(field)
                kv_array.append(value)
            result.append([entry_id, kv_array])
        return result
    else:
        # Parse the ID and return entries after it
        try:
            start_ms, start_seq = parse_stream_id(stream_id_str)
            if start_ms is None:
                return []
            
            matching_entries = []
            for entry_id, kv_dict in entries:
                entry_ms, entry_seq = parse_stream_id(entry_id)
                
                # Include entries strictly greater than the given ID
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
    
    current_time = time.time() * 1000  # Convert to milliseconds
    expiry_time = expiry_times[key]
    
    if current_time >= expiry_time:
        # Key has expired, remove it
        store.pop(key, None)
        expiry_times.pop(key, None)
        return True
    
    return False


def get_key_type(key):
    """
    Get the type of the value stored at a key.
    Returns: "string", "list", "set", "zset", "hash", "stream", "vectorset", or "none"
    For now, only handle "string" and "none".
    """
    with store_lock:
        # Check if key has expired
        if is_key_expired(key):
            return "none"
        
        if key not in store:
            return "none"
        
        value = store[key]
        
        if isinstance(value, str):
            return "string"
        elif isinstance(value, bytes):
            return "string"
        elif isinstance(value, list):
            return "list"
        elif isinstance(value, set):
            return "set"
        elif isinstance(value, dict):
            # Check if it's a stream (has a special marker)
            if "_stream_entries" in value:
                return "stream"
            # Check if it's a sorted set (members as keys, scores as values)
            # A zset is just a dict with no special markers
            # We can tell if it looks like a zset by checking if values are numbers
            elif len(value) > 0:
                # Check if all values are numbers (score-like)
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
            # Default to string for unknown types
            return "string"


def normalize_index(index, list_length):
    """
    Convert an index (possibly negative) to a positive index.
    Handles out-of-range negative indexes by treating them as 0.
    """
    if index < 0:
        # Negative index: convert from end
        positive_index = list_length + index
        # If out of range, treat as 0
        if positive_index < 0:
            return 0
        return positive_index
    else:
        # Positive index: return as-is
        return index


def notify_blocked_clients(key, element):
    """
    Notify the first blocked client waiting for a key that an element is available.
    Returns True if a client was notified, False otherwise.
    """
    with blocked_clients_lock:
        if key in blocked_clients and len(blocked_clients[key]) > 0:
            # Get the first (oldest) blocked client
            conn, event = blocked_clients[key].pop(0)
            # Clean up empty lists
            if len(blocked_clients[key]) == 0:
                del blocked_clients[key]
            # Signal the event to wake up the blocked client
            event.set()
            return True
    return False


def notify_blocked_streams(key):
    """
    Notify all blocked clients waiting for a stream that new data is available.
    Returns the number of clients notified.
    """
    notified_count = 0
    with blocked_streams_lock:
        if key in blocked_streams and len(blocked_streams[key]) > 0:
            # Get all blocked clients for this key
            to_notify = blocked_streams[key][:]
            # Clear the list
            blocked_streams[key] = []
            del blocked_streams[key]
            
            # Signal all waiting clients
            for conn, context in to_notify:
                context['event'].set()
                notified_count += 1
    
    return notified_count


def generate_stream_id(current_timestamp_ms, entry_count_at_ms):
    """
    Generate a stream ID in the format: timestamp-sequence
    where timestamp is in milliseconds and sequence is the entry count at that timestamp.
    """
    return f"{current_timestamp_ms}-{entry_count_at_ms}"


def parse_stream_id(stream_id_str):
    """
    Parse a stream ID string into (milliseconds_time, sequence_number).
    Returns (milliseconds_time, sequence_number) or (None, None) if invalid format.
    
    Handles:
    - Explicit format: "1526919030473-0" (both parts are numbers)
    - Auto-sequence format: "1526919030474-*" (time part is number, sequence is *)
    - Full auto-generation: "*" (entire ID is auto-generated)
    - Special "$" marker for XREAD (indicates read from latest)
    """
    # Handle special $ marker for XREAD
    if stream_id_str == "$":
        return "\\$", "\\$"  # Return special marker to indicate $
    
    # Handle full auto-generation case
    if stream_id_str == "*":
        # Return None, None to indicate full auto-generation needed
        return None, None
    
    try:
        parts = stream_id_str.split('-')
        if len(parts) != 2:
            return None, None
        
        milliseconds_time = int(parts[0])
        
        # Check if sequence part is "*"
        if parts[1] == "*":
            # Return milliseconds_time and None to indicate auto-generation needed
            return milliseconds_time, None
        else:
            # Try to parse as integer
            sequence_number = int(parts[1])
            return milliseconds_time, sequence_number
    except (ValueError, AttributeError):
        return None, None


def parse_range_id(range_id_str):
    """
    Parse a range ID for XRANGE queries.
    
    Handles:
    - Explicit format: "1526919030473-0" (both parts are numbers)
    - Partial format: "1526919030473" (only time part, sequence defaults)
    - Special "-" (use minimum/maximum)
    
    Returns (milliseconds_time, sequence_number) or raises ValueError if invalid.
    
    For start ID: defaults sequence to 0 if omitted.
    For end ID: defaults sequence to maximum (a very large number).
    
    This function assumes 'is_start' parameter will be passed elsewhere.
    For now, we'll handle it in the caller context.
    """
    if range_id_str == "-":
        # Minimum ID indicator (for start of range)
        return 0, 0
    elif range_id_str == "+":
        # Maximum ID indicator (for end of range)
        return 2**63 - 1, 2**63 - 1  # Use very large numbers
    
    try:
        if "-" in range_id_str:
            parts = range_id_str.split("-", 1)
            milliseconds_time = int(parts[0])
            sequence_number = int(parts[1])
            return milliseconds_time, sequence_number
        else:
            # Only time part provided
            milliseconds_time = int(range_id_str)
            # Sequence will be set by caller based on context (start vs end)
            return milliseconds_time, None
    except (ValueError, AttributeError):
        raise ValueError(f"Invalid range ID: {range_id_str}")


def compare_stream_ids(id1_ms, id1_seq, id2_ms, id2_seq):
    """
    Compare two stream IDs.
    Returns:
    -1 if id1 < id2
     0 if id1 == id2
     1 if id1 > id2
    """
    if id1_ms < id2_ms:
        return -1
    elif id1_ms > id2_ms:
        return 1
    else:
        # milliseconds_time is equal, compare sequence
        if id1_seq < id2_seq:
            return -1
        elif id1_seq > id2_seq:
            return 1
        else:
            return 0


def is_stream_id_valid(new_id_str, last_id_str=None):
    """
    Validate a stream ID.
    
    Rules:
    1. The ID must be strictly greater than 0-0 (minimum valid ID is 0-1).
    2. If there's a last ID, the new ID must be strictly greater than it.
    3. If the sequence number is None (auto-generate case), special rules apply.
    4. If both parts are None (full auto-generation with "*"), use current time.
    
    Returns:
    - (True, None, final_id) if valid
    - (False, error_message, None) if invalid
    """
    # Parse the new ID
    new_ms, new_seq = parse_stream_id(new_id_str)
    
    # Handle full auto-generation case (new_ms is None)
    if new_ms is None and new_seq is None:
        # Use current Unix time in milliseconds for the time part
        # and 0 for the sequence number (unless we need to increment)
        current_time_ms = int(time.time() * 1000)
        
        if last_id_str is not None:
            last_ms, last_seq = parse_stream_id(last_id_str)
            
            if last_ms is None or last_seq is None:
                # Only happens if last_id_str is "*" or invalid, shouldn't occur
                return False, "ERR invalid last stream ID", None
            
            if current_time_ms > last_ms:
                # Different time part, sequence starts at 0
                final_id = f"{current_time_ms}-0"
                return True, None, final_id
            elif current_time_ms == last_ms:
                # Same time part, increment sequence
                final_seq = last_seq + 1
                final_id = f"{current_time_ms}-{final_seq}"
                return True, None, final_id
            else:
                # current_time_ms < last_ms, shouldn't happen in normal circumstances
                # but if it does, use last_ms + 1
                final_id = f"{last_ms + 1}-0"
                return True, None, final_id
        else:
            # No last ID, this is the first entry
            # Special case: if time part is 0, sequence starts at 1
            if current_time_ms == 0:
                final_id = f"{current_time_ms}-1"
            else:
                final_id = f"{current_time_ms}-0"
            return True, None, final_id
    
    # Handle auto-sequence case (new_ms is not None, new_seq is None)
    if new_seq is None:
        # Auto-generate only the sequence number
        if last_id_str is not None:
            last_ms, last_seq = parse_stream_id(last_id_str)
            
            if last_ms is None:
                return False, "ERR invalid last stream ID", None
            
            if new_ms > last_ms:
                # Different time part, sequence starts at 0
                final_id = f"{new_ms}-0"
                return True, None, final_id
            elif new_ms == last_ms:
                # Same time part, increment sequence
                if last_seq is None:
                    # This shouldn't happen, but handle it
                    return False, "ERR invalid last stream ID sequence", None
                final_seq = last_seq + 1
                final_id = f"{new_ms}-{final_seq}"
                return True, None, final_id
            else:
                # new_ms < last_ms, invalid
                return False, "ERR The ID specified in XADD is equal or smaller than the target stream top item", None
        else:
            # No last ID, this is the first entry
            # Special case: if time part is 0, sequence starts at 1
            if new_ms == 0:
                final_id = f"{new_ms}-1"
            else:
                final_id = f"{new_ms}-0"
            return True, None, final_id
    
    # Explicit ID case (new_seq is not None)
    # Check if ID is greater than 0-0
    if new_ms == 0 and new_seq == 0:
        return False, "ERR The ID specified in XADD must be greater than 0-0", None
    
    # If there's a last ID, check that new ID is strictly greater
    if last_id_str is not None:
        last_ms, last_seq = parse_stream_id(last_id_str)
        
        if last_ms is None:
            return False, "ERR invalid last stream ID", None
        
        # Handle case where last_seq is None (shouldn't happen in explicit case)
        if last_seq is None:
            return False, "ERR invalid last stream ID sequence", None
        
        # New ID must be strictly greater than last ID
        if new_ms > last_ms:
            # milliseconds_time is greater, so this is valid
            return True, None, new_id_str
        elif new_ms == last_ms:
            # milliseconds_time is equal, check sequence number
            if new_seq > last_seq:
                return True, None, new_id_str
            else:
                return False, "ERR The ID specified in XADD is equal or smaller than the target stream top item", None
        else:
            # milliseconds_time is smaller, invalid
            return False, "ERR The ID specified in XADD is equal or smaller than the target stream top item", None
    
    return True, None, new_id_str


def handle_replica_ack(replica_addr, offset):
    """
    Handle a REPLCONF ACK response from a replica.
    
    Updates the replica_acks dictionary to track the current offset
    acknowledged by the replica.
    """
    with replica_acks_lock:
        replica_acks[replica_addr] = offset
        print(f"Replica {replica_addr} acknowledged offset {offset}")


def handle_client(conn, addr):
    """Handle a single client connection."""
    global active_connections
    
    print(f"Client connected: {addr}")
    
    with connections_lock:
        active_connections += 1
    
    # Initialize transaction state for this connection
    conn_id = id(conn)
    with transaction_states_lock:
        transaction_states[conn_id] = {
            "in_transaction": False,
            "queued_commands": []
        }
    
    # Initialize watched keys for this connection
    with watched_keys_lock:
        watched_keys[conn_id] = set()
    
    # Initialize dirty watched keys for this connection
    with dirty_watched_keys_lock:
        dirty_watched_keys[conn_id] = set()
    
    # Initialize client subscriptions tracking
    with client_subscriptions_lock:
        client_subscriptions[conn_id] = set()
    
    # Initialize client subscription mode state
    with client_subscription_modes_lock:
        client_subscription_modes[conn_id] = False
    
    # Register this connection's socket for message delivery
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
                
                # Parse the RESP command
                command_parts = parse_resp(data)
                
                if not command_parts:
                    continue
                
                # Get the command (case-insensitive)
                command = command_parts[0].upper()
                
                # Check if this is a PSYNC command from a replica
                # This indicates the start of a replication connection
                if command == "PSYNC":
                    # Execute PSYNC to send RDB file and FULLRESYNC response
                    response = execute_command(command_parts)
                    conn.sendall(response)
                    
                    # Mark this as a replica connection
                    is_replica_connection = True
                    replica_id = addr
                    
                    # Register this replica connection in a way that keeps it open
                    with replicas_lock:
                        replicas[replica_id] = conn
                    
                    # Initialize the replica's acknowledged offset
                    with replica_acks_lock:
                        replica_acks[replica_id] = 0
                    
                    print(f"Replica connected and registered: {addr}")
                    print(f"Replica {replica_id} is now ready to receive commands")
                    
                    # Keep reading from this connection to listen for GETACK responses and ACKs
                    # For replicas, we just keep the connection open
                    # and the master will send commands to it
                    while True:
                        try:
                            # Try to receive more data from the replica
                            # This will block until more data is received
                            # For replicas, we just keep the connection open
                            data = conn.recv(1024)
                            if not data:
                                # Connection closed
                                break
                            # Parse and handle REPLCONF ACK responses
                            ack_command_parts = parse_resp(data)
                            if ack_command_parts and len(ack_command_parts) >= 3:
                                if ack_command_parts[0].upper() == "REPLCONF" and ack_command_parts[1].upper() == "ACK":
                                    # This is an ACK response, track the offset
                                    try:
                                        offset = int(ack_command_parts[2])
                                        handle_replica_ack(replica_id, offset)
                                    except (ValueError, IndexError):
                                        pass
                        except (socket.error, BrokenPipeError):
                            # Connection error
                            break
                    # Exit the loop when replica disconnects
                    break
                
                # Check if we're in subscription mode
                with client_subscription_modes_lock:
                    is_subscription_mode = client_subscription_modes[conn_id]
                
                if is_subscription_mode:
                    # In subscription mode, only specific commands are allowed
                    allowed_commands = ["SUBSCRIBE", "PSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "PING", "QUIT", "RESET"]
                    
                    if command in allowed_commands:
                        # Handle subscription commands
                        if command == "SUBSCRIBE":
                            # Add channels to subscription
                            for channel in command_parts[1:]:
                                # Add channel to this client's subscriptions
                                with client_subscriptions_lock:
                                    was_new = channel not in client_subscriptions[conn_id]
                                    client_subscriptions[conn_id].add(channel)
                                    subscription_count = len(client_subscriptions[conn_id])
                                
                                # Also add this connection to the subscribers list for the channel
                                with subscribers_lock:
                                    if channel not in subscribers:
                                        subscribers[channel] = set()
                                    subscribers[channel].add(conn_id)
                                
                                # Send subscription confirmation
                                response = b"*3\r\n"
                                response += b"$9\r\nsubscribe\r\n"
                                response += encode_bulk_string(channel)
                                response += encode_integer(subscription_count)
                                conn.sendall(response)
                        elif command == "UNSUBSCRIBE":
                            # Remove channels from subscription
                            if len(command_parts) > 1:
                                channels_to_remove = command_parts[1:]
                            else:
                                # UNSUBSCRIBE with no arguments means unsubscribe from all channels
                                with client_subscriptions_lock:
                                    channels_to_remove = list(client_subscriptions[conn_id])
                            
                            for channel in channels_to_remove:
                                # Get current subscription count before removal
                                with client_subscriptions_lock:
                                    if channel in client_subscriptions[conn_id]:
                                        client_subscriptions[conn_id].remove(channel)
                                
                                # Also remove this connection from the subscribers list for the channel
                                with subscribers_lock:
                                    if channel in subscribers:
                                        subscribers[channel].discard(conn_id)
                                        if len(subscribers[channel]) == 0:
                                            del subscribers[channel]
                                
                                # Get the remaining subscription count
                                with client_subscriptions_lock:
                                    subscription_count = len(client_subscriptions[conn_id])
                                
                                # Send unsubscription confirmation
                                response = b"*3\r\n"
                                response += b"$11\r\nunsubscribe\r\n"
                                response += encode_bulk_string(channel)
                                response += encode_integer(subscription_count)
                                conn.sendall(response)
                            
                            # If no more subscriptions, exit subscription mode
                            with client_subscriptions_lock:
                                if len(client_subscriptions[conn_id]) == 0:
                                    with client_subscription_modes_lock:
                                        client_subscription_modes[conn_id] = False
                        elif command == "PING":
                            # PING in subscription mode has special response format
                            # Response: *2\r\n$4\r\npong\r\n$0\r\n\r\n
                            response = b"*2\r\n"
                            response += b"$4\r\npong\r\n"
                            response += b"$0\r\n\r\n"
                            conn.sendall(response)
                        elif command == "QUIT":
                            # QUIT command to close the connection
                            conn.sendall(b"+OK\r\n")
                            break
                    else:
                        # Other commands are not allowed in subscription mode
                        conn.sendall(encode_error(f"ERR can't execute '{command.lower()}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"))
                    continue
                
                # Handle SUBSCRIBE command - enters subscription mode
                if command == "SUBSCRIBE":
                    # Mark this client as being in subscription mode
                    with client_subscription_modes_lock:
                        client_subscription_modes[conn_id] = True
                    
                    # Add channels to subscription
                    for channel in command_parts[1:]:
                        with client_subscriptions_lock:
                            client_subscriptions[conn_id].add(channel)
                            subscription_count = len(client_subscriptions[conn_id])
                        
                        # Also add this connection to the subscribers list for the channel
                        with subscribers_lock:
                            if channel not in subscribers:
                                subscribers[channel] = set()
                            subscribers[channel].add(conn_id)
                        
                        # Send subscription confirmation for each channel
                        response = b"*3\r\n"
                        response += b"$9\r\nsubscribe\r\n"
                        response += encode_bulk_string(channel)
                        response += encode_integer(subscription_count)
                        conn.sendall(response)
                    continue
                
                # Check if we're in a transaction
                with transaction_states_lock:
                    in_transaction = transaction_states[conn_id]["in_transaction"]
                
                # Handle MULTI command
                if command == "MULTI":
                    if in_transaction:
                        # MULTI called inside a transaction
                        conn.sendall(encode_error("ERR MULTI calls can not be nested"))
                    else:
                        # Start a transaction
                        with transaction_states_lock:
                            transaction_states[conn_id]["in_transaction"] = True
                            transaction_states[conn_id]["queued_commands"] = []
                        conn.sendall(encode_simple_string("OK"))
                
                # Handle WATCH command
                elif command == "WATCH":
                    if in_transaction:
                        # WATCH called inside a transaction
                        conn.sendall(encode_error("ERR WATCH inside MULTI is not allowed"))
                    else:
                        # WATCH called outside transaction
                        if len(command_parts) < 2:
                            conn.sendall(encode_error("ERR wrong number of arguments for 'watch' command"))
                        else:
                            # Add keys to watched set
                            with watched_keys_lock:
                                for key in command_parts[1:]:
                                    watched_keys[conn_id].add(key)
                            conn.sendall(encode_simple_string("OK"))
                
                # Handle UNWATCH command
                elif command == "UNWATCH":
                    if in_transaction:
                        # UNWATCH called inside a transaction
                        conn.sendall(encode_error("ERR UNWATCH inside MULTI is not allowed"))
                    else:
                        # UNWATCH called outside transaction
                        # Clear all watched keys for this connection
                        with watched_keys_lock:
                            watched_keys[conn_id] = set()
                        
                        # Clear dirty watched keys for this connection
                        with dirty_watched_keys_lock:
                            dirty_watched_keys[conn_id] = set()
                        
                        # Return +OK
                        conn.sendall(encode_simple_string("OK"))
                
                # Handle EXEC command
                elif command == "EXEC":
                    with transaction_states_lock:
                        is_in_transaction = transaction_states[conn_id]["in_transaction"]
                        queued_commands = transaction_states[conn_id]["queued_commands"][:]
                        # Mark transaction as complete
                        transaction_states[conn_id]["in_transaction"] = False
                        transaction_states[conn_id]["queued_commands"] = []
                    
                    if not is_in_transaction:
                        # EXEC called without MULTI
                        conn.sendall(encode_error("ERR EXEC without MULTI"))
                    else:
                        # Check if any watched keys have been modified
                        with dirty_watched_keys_lock:
                            has_dirty_keys = len(dirty_watched_keys.get(conn_id, set())) > 0
                        
                        if has_dirty_keys:
                            # Transaction aborted due to watched key modification
                            # Clear the watch state
                            with watched_keys_lock:
                                watched_keys[conn_id] = set()
                            with dirty_watched_keys_lock:
                                dirty_watched_keys[conn_id] = set()
                            
                            # Return null array
                            conn.sendall(encode_null_array())
                        else:
                            # Execute the queued commands and collect results
                            results = []
                            for queued_cmd in queued_commands:
                                # Execute each command and collect the raw response
                                cmd_response = execute_command(queued_cmd)
                                results.append(cmd_response)
                            
                            # Clear the watch state after successful execution
                            with watched_keys_lock:
                                watched_keys[conn_id] = set()
                            with dirty_watched_keys_lock:
                                dirty_watched_keys[conn_id] = set()
                            
                            # Build the array response
                            if not results:
                                # Empty transaction
                                response = encode_array([])
                                conn.sendall(response)
                            else:
                                # Build array of results as a string array representation
                                # We need to parse the results and re-encode them as an array
                                array_response = build_array_from_responses(results)
                                conn.sendall(array_response)
                
                # Handle DISCARD command
                elif command == "DISCARD":
                    with transaction_states_lock:
                        is_in_transaction = transaction_states[conn_id]["in_transaction"]
                        if is_in_transaction:
                            transaction_states[conn_id]["in_transaction"] = False
                            transaction_states[conn_id]["queued_commands"] = []
                    
                    # Clear the watch state after DISCARD
                    with watched_keys_lock:
                        watched_keys[conn_id] = set()
                    with dirty_watched_keys_lock:
                        dirty_watched_keys[conn_id] = set()
                    
                    if not is_in_transaction:
                        conn.sendall(encode_error("ERR DISCARD without MULTI"))
                    else:
                        conn.sendall(encode_simple_string("OK"))
                
                # Handle other commands
                else:
                    if in_transaction:
                        # We're in a transaction and this is not a transaction control command
                        # Queue the command and return "+QUEUED\r\n"
                        with transaction_states_lock:
                            transaction_states[conn_id]["queued_commands"].append(command_parts)
                        conn.sendall(encode_simple_string("QUEUED"))
                    else:
                        # Normal command execution
                        response = execute_command(command_parts)
                        conn.sendall(response)
    finally:
        with connections_lock:
            active_connections -= 1
        
        # Clean up transaction state for this connection
        with transaction_states_lock:
            transaction_states.pop(conn_id, None)
        
        # Clean up watched keys for this connection
        with watched_keys_lock:
            watched_keys.pop(conn_id, None)
        
        # Clean up dirty watched keys for this connection
        with dirty_watched_keys_lock:
            dirty_watched_keys.pop(conn_id, None)
        
        # Clean up client subscriptions
        with client_subscriptions_lock:
            subscribed_channels = client_subscriptions.pop(conn_id, set())
        
        # Remove this connection from all subscriber lists
        with subscribers_lock:
            for channel in subscribed_channels:
                if channel in subscribers:
                    subscribers[channel].discard(conn_id)
                    if len(subscribers[channel]) == 0:
                        del subscribers[channel]
        
        # Clean up client subscription mode state
        with client_subscription_modes_lock:
            client_subscription_modes.pop(conn_id, None)
        
        # Clean up connection socket mapping
        with connection_sockets_lock:
            connection_sockets.pop(conn_id, None)
        
        # Clean up replica connection if it was a replica
        if is_replica_connection and replica_id is not None:
            with replicas_lock:
                if replica_id in replicas:
                    try:
                        replicas[replica_id].close()
                    except:
                        pass
                    del replicas[replica_id]
                    print(f"Replica {replica_id} disconnected")
            
            # Also clean up replica acknowledgments
            with replica_acks_lock:
                replica_acks.pop(replica_id, None)
        
        print(f"Client disconnected: {addr}")


def build_array_from_responses(responses):
    """
    Build a RESP array from a list of raw RESP responses.
    
    This function takes a list of RESP-encoded byte responses and combines them
    into a single RESP array response.
    """
    if not responses:
        return b"*0\r\n"
    
    # Start with array header
    result = f"*{len(responses)}\r\n".encode('utf-8')
    
    # Add each response as an array element
    for resp in responses:
        result += resp
    
    return result


class MetricsHandler(BaseHTTPRequestHandler):
    """HTTP request handler for Prometheus metrics."""
    
    def do_GET(self):
        """Handle GET requests."""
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
        """Suppress default logging."""
        pass


def run_metrics_server(port):
    """Run the Prometheus metrics HTTP server."""
    metrics_server = HTTPServer(('0.0.0.0', 8100), MetricsHandler)
    print("Prometheus metrics server listening on 0.0.0.0:8100")
    metrics_server.serve_forever()


def parse_arguments():
    """
    Parse command-line arguments.
    
    Supports:
    --port <port_number>: Specify the port for the Redis server (default: 6379)
    --replicaof <host> <port>: Specify this server as a replica of another server
    --dir <directory>: Specify the directory where RDB file is stored
    --dbfilename <filename>: Specify the name of the RDB file
    --appendonly <yes|no>: Enable or disable AOF persistence
    --appenddirname <dirname>: Specify the subdirectory for AOF files
    --appendfilename <filename>: Specify the name of the AOF file
    --appendfsync <no|always|everysec>: Specify how often to flush AOF to disk
    
    Returns the port number.
    Sets global server_role, replicaof_config, replica_port, rdb_dir, rdb_dbfilename, 
    and AOF configuration variables based on arguments.
    """
    global server_role, replicaof_config, replica_port, rdb_dir, rdb_dbfilename
    global aof_dir, appendonly, appenddirname, appendfilename, appendfsync
    
    port = 6379  # Default port
    
    i = 1
    while i < len(sys.argv):
        arg = sys.argv[i]
        
        if arg == "--port" and i + 1 < len(sys.argv):
            try:
                port = int(sys.argv[i + 1])
                replica_port = port  # Store the port for REPLCONF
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
            aof_dir = rdb_dir  # Set AOF directory to the same as RDB directory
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
    """
    Parse and return the byte length of the next RESP command in the buffer.
    
    Returns the index right after the complete command, or -1 if incomplete.
    """
    if not buffer or buffer[0:1] != b'*':
        return -1
    
    try:
        # Find the first \r\n to get array length
        first_crlf = buffer.find(b'\r\n')
        if first_crlf == -1:
            return -1
        
        array_length = int(buffer[1:first_crlf].decode('utf-8'))
        pos = first_crlf + 2
        
        # Parse each array element
        for _ in range(array_length):
            # Look for $ (bulk string marker)
            dollar_idx = buffer.find(b'$', pos)
            if dollar_idx == -1:
                return -1
            
            # Find \r\n after $
            crlf_idx = buffer.find(b'\r\n', dollar_idx)
            if crlf_idx == -1:
                return -1
            
            # Get bulk string length
            bulk_len = int(buffer[dollar_idx + 1:crlf_idx].decode('utf-8'))
            
            # Calculate where the bulk string data should end
            data_start = crlf_idx + 2
            data_end = data_start + bulk_len
            
            if len(buffer) < data_end + 2:
                return -1
            
            # Move position after this bulk string
            pos = data_end + 2
        
        return pos
    except (ValueError, UnicodeDecodeError, IndexError):
        return -1


def handle_replica_connection(master_socket, initial_buffer=b""):
    """
    Handle the replica connection to the master after handshake.

    Listen for propagated commands and respond to REPLCONF GETACK requests.
    
    Track the byte length of each command processed and update replica_offset accordingly.
    """
    global replica_offset
    
    try:
        buffer = initial_buffer
        master_socket.settimeout(1.0)

        while True:
            try:
                # Parse all complete commands currently in the buffer first
                while len(buffer) > 0:
                    idx = parse_next_resp_command(buffer)
                    if idx == -1:
                        # Incomplete command, wait for more data
                        break

                    # Extract the command bytes
                    command_data = buffer[:idx]
                    command_parts = parse_resp(command_data)

                    if command_parts and len(command_parts) > 0:
                        command_upper = [c.upper() if isinstance(c, str) else c for c in command_parts]
                        command_name = command_upper[0] if command_upper else ""

                        print(f"Received command from master: {command_name}")

                        if (len(command_upper) >= 3 and
                            command_upper[0] == "REPLCONF" and
                            command_upper[1] == "GETACK"):
                            # Report the offset of commands processed *before* this GETACK
                            with replica_offset_lock:
                                current_offset = replica_offset

                            ack_response = encode_array(["REPLCONF", "ACK", str(current_offset)])
                            try:
                                master_socket.sendall(ack_response)
                                print(f"Sent REPLCONF ACK {current_offset} to master in response to REPLCONF GETACK")
                            except (socket.error, BrokenPipeError) as e:
                                print(f"Error sending ACK to master: {e}")
                                return

                            # Include GETACK's bytes in the offset *after* replying
                            with replica_offset_lock:
                                replica_offset += len(command_data)
                            print(f"Updated replica offset to {replica_offset} after processing {command_name}")
                        else:
                            # Execute the command
                            execute_command(command_parts, is_propagated=True)
                            print(f"Applied propagated command: {command_name}")

                            with replica_offset_lock:
                                replica_offset += len(command_data)
                            print(f"Updated replica offset to {replica_offset} after processing {command_name}")

                    # Remove the processed command from the buffer
                    buffer = buffer[idx:]

                # Receive more data from the master
                data = master_socket.recv(4096)
                if not data:
                    print("Master connection closed")
                    break

                buffer += data

            except socket.timeout:
                continue
            except (socket.error, BrokenPipeError) as e:
                print(f"Master connection error: {e}")
                break

    finally:
        try:
            master_socket.close()
        except Exception:
            pass
        print("Replica connection to master closed")


def connect_to_master():
    """
    Connect to the master server and perform the initial handshake.
    
    The handshake consists of:
    1. Send PING command as RESP array
    2. Send REPLCONF listening-port <PORT>
    3. Send REPLCONF capa psync2
    4. Send PSYNC ? -1
    
    For this stage, we implement all four steps and then listen for propagated commands
    and respond to REPLCONF GETACK commands.
    """
    global replicaof_config, replica_port
    
    if replicaof_config is None:
        return  # Not a replica, skip master connection
    
    master_host, master_port = replicaof_config
    
    try:
        # Connect to the master
        master_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        master_socket.connect((master_host, master_port))
        
        print(f"Connected to master at {master_host}:{master_port}")
        
        # Step 1: Send PING command as RESP array
        ping_command = encode_array(["PING"])
        master_socket.sendall(ping_command)
        print(f"Sent PING command to master")
        
        # Receive response from master
        response = master_socket.recv(1024)
        print(f"Received response from master: {response}")
        
        # Step 2: Send REPLCONF listening-port <PORT>
        replconf_port_command = encode_array(["REPLCONF", "listening-port", str(replica_port)])
        master_socket.sendall(replconf_port_command)
        print(f"Sent REPLCONF listening-port {replica_port} to master")
        
        # Receive response from master (should be +OK\r\n)
        response = master_socket.recv(1024)
        print(f"Received response from master: {response}")
        
        # Step 3: Send REPLCONF capa psync2
        replconf_capa_command = encode_array(["REPLCONF", "capa", "psync2"])
        master_socket.sendall(replconf_capa_command)
        print(f"Sent REPLCONF capa psync2 to master")
        
        # Receive response from master (should be +OK\r\n)
        response = master_socket.recv(1024)
        print(f"Received response from master: {response}")
        
        # Step 4: Send PSYNC ? -1
        psync_command = encode_array(["PSYNC", "?", "-1"])
        master_socket.sendall(psync_command)
        print(f"Sent PSYNC ? -1 to master")
        
        # Receive response from master (should be +FULLRESYNC <REPL_ID> 0\r\n followed by RDB)
        # We need to properly handle the binary RDB data
        buffer = b""
        fullresync_received = False
        rdb_size = None
        rdb_consumed = False
        
        # Set a timeout for the initial handshake
        master_socket.settimeout(5.0)
        
        buffer = b""
        remaining_buffer = b""
        fullresync_received = False
        fullresync_end_idx = None
        rdb_size = None
        rdb_consumed = False

        # Set a timeout for the initial handshake
        master_socket.settimeout(5.0)

        while not rdb_consumed:
            try:
                chunk = master_socket.recv(4096)
                if not chunk:
                    break
                buffer += chunk

                # Step 1: Parse +FULLRESYNC line once
                if not fullresync_received:
                    fullresync_line_end = buffer.find(b'\r\n')
                    if fullresync_line_end != -1:
                        fullresync_line = buffer[:fullresync_line_end].decode('utf-8')
                        if fullresync_line.startswith('+FULLRESYNC'):
                            print("Received FULLRESYNC response from master")
                            fullresync_received = True
                            fullresync_end_idx = fullresync_line_end + 2

                # Step 2: Once FULLRESYNC is seen, check RDB $<len>\r\n and full RDB payload on every chunk
                if fullresync_received and fullresync_end_idx is not None:
                    rest = buffer[fullresync_end_idx:]
                    rdb_size_line_end = rest.find(b'\r\n')
                    if rdb_size_line_end != -1:
                        rdb_size_line = rest[:rdb_size_line_end].decode('utf-8')
                        if rdb_size_line.startswith('$'):
                            try:
                                if rdb_size is None:
                                    rdb_size = int(rdb_size_line[1:])
                                    print(f"RDB file size: {rdb_size} bytes")

                                total_needed = fullresync_end_idx + rdb_size_line_end + 2 + rdb_size
                                if len(buffer) >= total_needed:
                                    remaining_buffer = buffer[total_needed:]
                                    print("Handshake complete, listening for propagated commands and ACK requests from master")
                                    rdb_consumed = True
                            except ValueError:
                                pass
            except socket.timeout:
                print("Timeout waiting for master response during handshake")
                break

        if rdb_consumed:
            # Handshake successful, now listen for commands from master
            handle_replica_connection(master_socket, remaining_buffer)
        else:
            print("Error: Failed to complete handshake with master")
        
    except Exception as e:
        print(f"Error connecting to master: {e}")


def create_aof_directory_and_files():
    """
    Ensure the append-only directory exists and optionally create an empty AOF file and manifest.
    
    This function:
    1. Creates the directory at: <dir>/<appenddirname>/  (only if it doesn't exist)
    2. If the directory didn't exist before (newly created):
       - Creates an empty AOF file at: <dir>/<appenddirname>/<appendfilename>.1.incr.aof
       - Creates a manifest file at: <dir>/<appenddirname>/<appendfilename>.manifest
         containing: file <appendfilename>.1.incr.aof seq 1 type i\n
    3. If the directory already exists:
       - Don't create or overwrite anything (the directory already has files from tester)
    
    If AOF is not enabled, nothing is created.
    """
    global appendonly, aof_dir, appenddirname, appendfilename
    
    # Only process if AOF is enabled
    if appendonly.lower() != "yes":
        print(f"AOF persistence is disabled (appendonly={appendonly}), skipping AOF setup")
        return
    
    # Determine the full path for the AOF directory
    if aof_dir:
        # aof_dir is already set from --dir
        full_aof_path = os.path.join(aof_dir, appenddirname)
    else:
        # Use current working directory as base
        full_aof_path = os.path.join(os.getcwd(), appenddirname)
    
    # Check if directory already exists
    dir_already_exists = os.path.exists(full_aof_path)
    
    # Create the directory if it doesn't exist
    try:
        if not dir_already_exists:
            os.makedirs(full_aof_path)
            print(f"Created AOF directory: {full_aof_path}")
        else:
            print(f"AOF directory already exists: {full_aof_path}")
    except Exception as e:
        print(f"Error creating AOF directory {full_aof_path}: {e}")
        return
    
    # Only create empty files if the directory was just created
    if not dir_already_exists:
        # Create the empty AOF file
        aof_filename = f"{appendfilename}.1.incr.aof"
        aof_file_path = os.path.join(full_aof_path, aof_filename)
        
        try:
            # Create an empty file
            with open(aof_file_path, 'w') as f:
                pass  # Create empty file
            print(f"Created empty AOF file: {aof_file_path}")
        except Exception as e:
            print(f"Error creating AOF file {aof_file_path}: {e}")
            return
        
        # Create the manifest file
        manifest_filename = f"{appendfilename}.manifest"
        manifest_file_path = os.path.join(full_aof_path, manifest_filename)
        
        try:
            # Manifest file contains: file <appendfilename>.1.incr.aof seq 1 type i\n
            manifest_content = f"file {aof_filename} seq 1 type i\n"
            
            with open(manifest_file_path, 'w') as f:
                f.write(manifest_content)
            
            print(f"Created manifest file: {manifest_file_path}")
            print(f"Manifest content: {manifest_content.strip()}")
        except Exception as e:
            print(f"Error creating manifest file {manifest_file_path}: {e}")


def main():
    global server_role
    
    print("Logging starts here.")
    
    # Parse command-line arguments to get the port and replication config
    port = parse_arguments()

    # Create the AOF directory and files (only if necessary)
    create_aof_directory_and_files()

    # Replay commands from the AOF file on startup
    replay_aof_file()

    # Load RDB file if configured
    if rdb_dir and rdb_dbfilename:
        rdb_file_path = os.path.join(rdb_dir, rdb_dbfilename)
        print(f"Loading RDB file from: {rdb_file_path}")
        load_rdb_file(rdb_file_path)

    # If this is a replica, connect to the master in a separate thread
    if replicaof_config is not None:
        master_thread = threading.Thread(
            target=connect_to_master,
            daemon=True
        )
        master_thread.start()

    # Start metrics server in a separate daemon thread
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
        
        # Create a new thread to handle this client
        client_thread = threading.Thread(
            target=handle_client,
            args=(conn, addr),
            daemon=True
        )
        client_thread.start()


if __name__ == "__main__":
    main()
