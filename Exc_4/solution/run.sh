#!/bin/sh

docker network create app-net 2>/dev/null || true
docker volume create pgdata 2>/dev/null || true
docker rm -f exc_db orderservice 2>/dev/null || true

# DB
docker run -d \
    --name exc_db \
    --network app-net \
    -p 5432:5432 \
    -e POSTGRES_PASSWORD=mypassword \
    -v pgdata:/var/lib/postgresql/18/docker \
    postgres:18

# wait for readiness
until docker exec exc_db pg_isready -h 127.0.0.1 2>/dev/null; do sleep 1; done

# App
docker build -t orderservice .
docker run --name orderservice -p 3000:3000 --network app-net --env-file debug.env orderservice   