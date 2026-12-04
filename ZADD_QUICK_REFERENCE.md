# ZADD Command - Quick Reference

## Overview
The ZADD command adds or updates members in a Redis sorted set with their associated scores.

## Syntax
```
ZADD key [NX|XX] [CH] score member [score member ...]
```

## Parameters

| Parameter | Description |
|-----------|-------------|
| `key` | The name of the sorted set |
| `NX` | (Optional) Only add new members, don't update existing ones |
| `XX` | (Optional) Only update existing members, don't add new ones |
| `CH` | (Optional) Return count of changed elements instead of just added elements |
| `score` | Floating-point score for the member (can be `inf` or `-inf`) |
| `member` | The member to add/update (must be unique within the set) |

## Return Value

- **Without CH flag**: Returns the number of **newly added** members (integer)
  - Updates to existing members are NOT counted
  
- **With CH flag**: Returns the number of **changed** members (integer)
  - Includes both newly added members AND members whose scores were updated

## Responses

### Success
Returns a RESP Integer:
```
:1\r\n    (1 element added)
:3\r\n    (3 elements added)
:0\r\n    (0 elements added - all were updates or skipped by NX/XX)
```

### Error Cases

```
-ERR wrong number of arguments for 'zadd' command
-ERR value is not a valid float
-ERR syntax error
-WRONGTYPE Operation against a key holding the wrong kind of value
```

## Usage Examples

### 1. Add a Single Member
```
ZADD myzset 1 "one"
→ :1\r\n
```

### 2. Add Multiple Members
```
ZADD myzset 1 "one" 2 "two" 3 "three"
→ :3\r\n
```

### 3. Update Score of Existing Member (CH not set)
```
ZADD myzset 10 "one"      # First command: adds "one" with score 1
→ :1\r\n
ZADD myzset 2 "one"       # Second command: updates "one" to score 2
→ :0\r\n                  # 0 new members added (only updated)
```

### 4. Update Score with CH Flag
```
ZADD myzset CH 2 "one" 4 "four"  # Update "one", add "four"
→ :2\r\n                         # 1 updated + 1 added = 2 changed
```

### 5. Add Only New Members (NX Flag)
```
ZADD myzset NX 10 "one" 11 "eleven"
→ :1\r\n                         # Only "eleven" added (one already exists)
```

### 6. Update Only Existing Members (XX Flag)
```
ZADD myzset XX 10 "one" 20 "twenty"
→ :0\r\n                         # Only "one" updated (twenty doesn't exist)
```

## Implementation Details

### Internal Storage
Sorted sets are stored as Python dictionaries:
```python
{
    "member1": 1.5,      # score stored as float
    "member2": 2.3,
    "member3": 3.14159   # high precision storage
}
```

### Score Precision
- Scores are stored as 64-bit floating-point numbers
- Supports negative scores, zero, positive scores
- Supports `inf` and `-inf` for infinite scores

### Member Ordering
- Members are ordered by score (ascending)
- Members with equal scores maintain insertion order
- Scores must support direct numeric comparison

### Type Checking
- Automatically detects sorted set type
- Rejects operations mixing sorted sets with other types
- Returns `WRONGTYPE` error if key contains non-sorted-set data

## Related Commands

| Command | Purpose |
|---------|---------|
| `ZCARD` | Get the number of members in a sorted set |
| `ZRANGE` | Get members by index range |
| `ZRANGEBYSCORE` | Get members by score range |
| `ZRANK` | Get member rank by score (ascending) |
| `ZREVRANK` | Get member rank by score (descending) |
| `ZREM` | Remove members from a sorted set |
| `ZSET` | Update score (not standard Redis) |

## Performance Considerations

- **Time Complexity**: O(log N) where N is number of members
- **Space Complexity**: O(1) for single add, O(K) for multiple adds (K members)
- **Indexing**: Members are indexed by score for fast range queries

## Important Notes

1. **Member Uniqueness**: Each member must be unique within the sorted set
2. **Score Type**: Only numeric scores allowed (integers treated as floats)
3. **Idempotent**: Can safely call multiple times with same score
4. **Thread-Safe**: All operations are protected by locks for concurrent access
5. **Persistent**: Changes can be logged to AOF and replicated to replicas

## See Also
- [Redis ZADD Documentation](https://redis.io/commands/zadd)
- [Sorted Sets Guide](https://redis.io/topics/data-types-intro#sorted-sets)
