# 00 — 로컬 Cassandra 개발 환경

이번 작업은 Cassandra 애플리케이션 코드 구현이 아니라 **로컬 Cassandra 서버 환경 구축**이다.
Relay Server의 기존 코드는 수정하지 않는다.

## 1. 설치 및 실행 환경

| 항목 | 결과 |
|---|---|
| OS | Windows (WSL2 backend, Ubuntu + docker-desktop distro) |
| Docker client | 29.9.2 |
| Docker Compose | v5.6.1 (Compose v5, `docker compose` 명령) |
| Docker Engine | Docker Desktop 4.98.0, Server 29.9.2, `docker-desktop` (linux/x86_64). 작업 시작 시 Engine이 꺼져 있어 Docker Desktop을 직접 기동함 |
| 기존 프로젝트 Compose | 없음 (repo에 `docker-compose*.yml` / `compose*.yml` 없음) |
| 기존 컨테이너 | `mock-mosquitto` (stopped), `mock-kafka` (stopped). Cassandra와 무관하며 건드리지 않음 |
| 9042 포트 | 사전 점유 없음 (기동 전 `Get-NetTCPConnection -LocalPort 9042` 빈 결과) |

Docker가 이미 설치되어 있었으므로 별도 설치는 하지 않았다.

## 2. Cassandra 이미지 버전

- `cassandra:5.0.4` (Apache Cassandra 공식 이미지, 패치 버전 고정, `latest` 사용 안 함)
- 컨테이너 내 확인: `SELECT release_version FROM system.local` → `5.0.4`

## 3. Docker Compose 파일 위치

전용 Compose 파일을 별도로 구성했다. 기존 서비스와 충돌 방지를 위해 별도 project/network/volume을 사용한다.

- `docker/cassandra/docker-compose.yml`
- project name: `relay-cassandra`
- network: `relay-cassandra-net` (bridge, 전용)
- volume: `relay-cassandra-data` (named volume)

주요 설정:

- 단일 노드 (`CASSANDRA_SEEDS: cassandra`, `SimpleSnitch`, `datacenter1/rack1`)
- `container_name: relay-cassandra`
- `restart: unless-stopped`
- `9042:9042` 노출 (Native Transport)
- 개발용 JVM 힙: `MAX_HEAP_SIZE=1G`, `HEAP_NEWSIZE=256M`
- healthcheck: `cqlsh -e "DESCRIBE KEYSPACES"` (interval 15s, timeout 10s, retries 10, start_period 90s)

Keyspace/테이블 DDL은 이 Compose에 두지 않는다. 이후 Cassandra SchemaManager가 관리한다 (중복 정의 금지).

## 4. 컨테이너 실행 및 중지 명령

repo root (`vantiq-relayserver/`) 기준:

```powershell
# 기동
docker compose -f docker/cassandra/docker-compose.yml up -d

# 상태 / 로그
docker ps --format "table {{.Names}}\t{{.Image}}\t{{.Status}}\t{{.Ports}}"
docker logs relay-cassandra --tail 50

# Ready 확인
docker exec relay-cassandra nodetool status
docker exec relay-cassandra cqlsh -e "DESCRIBE KEYSPACES;"

# 중지 (데이터 유지)
docker compose -f docker/cassandra/docker-compose.yml stop

# 재시작
docker compose -f docker/cassandra/docker-compose.yml start

# 완전 삭제 (데이터 볼륨까지 삭제 — 필요할 때만)
docker compose -f docker/cassandra/docker-compose.yml down -v
```

## 5. 데이터 Volume 위치

- named volume: `relay-cassandra-data`
- 컨테이너 경로: `/var/lib/cassandra`
- Docker host mountpoint (Docker Desktop VM 내부): `/var/lib/docker/volumes/relay-cassandra-data/_data`
- `down` 만으로는 삭제되지 않는다. `-v` 를 붙여야 삭제된다.

## 6. 접속 정보

| 항목 | 값 |
|---|---|
| CQL (Native Transport) | `localhost:9042` (Host) / `cassandra:9042` (동일 Compose network 내부, 향후 앱 컨테이너용) |
| 클러스터명 | `relay-dev` |
| DC/Rack | `datacenter1` / `rack1` |
| 인증 | 없음 (기본 개발 설정) |
| cqlsh | `docker exec -it relay-cassandra cqlsh` |

Python 예시 (향후 SchemaManager용, 드라이버 설치 후):

```python
from cassandra.cluster import Cluster
cluster = Cluster(["127.0.0.1"], port=9042)
session = cluster.connect()
```

참고: 현재 Relay Server `.venv`에는 `cassandra-driver`가 설치되어 있지 않다 (확인: `pip show cassandra-driver` → not found). 이번 작업 범위가 서버 환경 구축이므로 드라이버는 설치하지 않았다.

## 7. 연결 테스트 결과 (2026-12-02)

| 검증 | 명령 / 방법 | 결과 |
|---|---|---|
| 컨테이너 실행 | `docker ps` | `relay-cassandra` Up, `health: healthy` (기동 약 60초 후) |
| 노드 Ready | `docker exec relay-cassandra nodetool status` | `UN 172.19.0.2 ... 100.0% rack1` |
| cqlsh 접속 | `docker exec relay-cassandra cqlsh -e "DESCRIBE KEYSPACES;"` | `system system_schema system_auth system_distributed system_traces ...` 정상 |
| 버전 | `SELECT release_version FROM system.local` | `5.0.4` |
| Host 9042 | PowerShell `TcpClient.Connect("127.0.0.1", 9042)` | OPEN |
| Relay venv 9042 | `.venv\python -c socket.create_connection(('127.0.0.1',9042))` | OK |

## 8. 문제 발생 시 확인 방법

1. Engine 꺼져 있음: `docker ps` 가 `failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine` 이면 Docker Desktop을 기동한다 (`%LOCALAPPDATA%\Programs\DockerDesktop\Docker Desktop.exe`).
2. 기동이 느림: 초회 기동은 이미지 pull + gossip + keyspace 초기화에 60~90초 걸린다. `health: starting` 이면 `docker logs relay-cassandra --tail 50` 으로 경과를 본다.
3. 9042 충돌: `Get-NetTCPConnection -LocalPort 9042` 로 점유 프로세스를 확인한다. 현재 구성은 Host 포트 고정 매핑이므로 충돌 시 Compose의 `"9042:9042"` 를 바꾸지 말고 점유 프로세스를 정리한다.
4. 기존 mock 컨테이너와 혼동: `mock-kafka`/`mock-mosquitto` 는 별도 `mock-sender_default` network에 있으며 중지 상태다. `relay-cassandra-net` 과 분리되어 있으므로 서로 영향을 주지 않는다.
5. 데이터 초기화: 스키마 꼬임이 의심되면 `down -v` 로 볼륨까지 삭제 후 `up -d` 로 재생성한다. 단 운영 데이터가 있으면 절대 사용하지 않는다.
6. DDL 중복 금지: keyspace/table 생성문을 Compose 초기화 스크립트로 추가하지 않는다. 개발용 Replication Factor는 단일 노드이므로 `1` 로 하며, 이 역시 SchemaManager 쪽에서만 정의한다.
