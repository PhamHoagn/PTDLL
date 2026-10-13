# Wildfire and PM2.5 Data Platform

Local development environment for integrating NASA FIRMS, OpenAQ, weather,
geospatial, time-series, machine-learning, and dashboard workloads.

## Prerequisites

- Docker Desktop with the WSL2 engine
- WSL integration enabled for `PTDLL-Ubuntu`
- Docker disk image stored on drive D

## Start the core stack

From PowerShell:

```powershell
cd D:\PTDLL
docker compose up -d --build
docker compose ps
```

From Ubuntu:

```bash
cd /mnt/d/PTDLL
docker compose up -d --build
docker compose ps
```

## Optional MongoDB profile

```bash
docker compose --profile full up -d
```

## Local endpoints

- PostgreSQL: `127.0.0.1:55432`
- S3-compatible API: `http://127.0.0.1:9000`
- MLflow: `http://127.0.0.1:5000`
- Grafana: `http://127.0.0.1:3000`
- MongoDB with the full profile: `127.0.0.1:27017`

Secrets are stored only in the untracked `.env` file. Do not commit it.

The local S3 endpoint uses LocalStack because the MinIO public container
registry requires authentication. Bucket names and S3 client code remain the
same, so MinIO or AWS S3 can replace it later without changing the lake layout.

## Stop services

```bash
docker compose down
```

Do not add `--volumes` unless persistent project data should also be deleted.
