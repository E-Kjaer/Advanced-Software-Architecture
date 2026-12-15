#!/bin/bash

set -euo pipefail

REDIS_HOST="redis"
REDIS_PORT=6379

echo "Waiting for Redis to become available..."

until redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" ping 2>/dev/null | grep -q PONG; do
    sleep 1
done

echo "Redis is ready. Initializing data..."

# Machine metadata
redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" HSET TAPPER:1 line_id A
redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" HSET TAPPER:2 line_id A
redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" HSET TAPPER:3 line_id A
redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" HSET SEALER:1 line_id A

# Machine ordering per line
redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" ZADD line:A:TAPPER \
    1 TAPPER:1 \
    2 TAPPER:2 \
    3 TAPPER:3

redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" ZADD line:A:SEALER \
    1 SEALER:1

# Overload rule
redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" HSET rule:overload \
    action STOP \
    scope same_line \
    target TAPPER

# Complete machine ordering
redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" ZADD line:A:machines \
    1 SEALER:1 \
    2 TAPPER:1 \
    3 TAPPER:2 \
    4 TAPPER:3

echo "Redis initialization completed successfully!"
