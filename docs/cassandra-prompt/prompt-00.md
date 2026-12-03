
/how

Relay Server에서 PostgreSQL과 Cassandra를 선택적으로 사용할 수 있도록 개발 환경을 준비하라.

이번 작업은 Cassandra 애플리케이션 코드 구현이 아니라 로컬 Cassandra 서버 환경 구축이다.

## 1. 환경 조사

- Windows 및 WSL 환경 확인
- Docker Desktop 설치 여부 확인
- Docker Engine 실행 여부 확인
- Docker Compose 사용 가능 여부 확인
- 기존 프로젝트의 Docker Compose 및 컨테이너 구성 확인
- 9042 포트 사용 여부 확인

Docker가 설치되어 있지 않으면 임의로 시스템에 설치하지 말고 필요한 설치 절차를 안내한다.

## 2. Cassandra 서버 구성

Docker를 사용할 수 있다면 공식 Apache Cassandra 이미지를 사용한다.

- 단일 노드 개발 환경
- 버전을 명시적으로 고정
- 컨테이너 재시작 정책 설정
- 데이터 영속성을 위한 Docker Volume
- Native Transport Port 9042 노출
- Health Check 구성
- 기존 Docker 서비스와 충돌 방지

기존 Docker Compose 파일이 있다면 먼저 구조를 분석하고 불필요하게 수정하지 않는다.

가능하면 Cassandra 전용 Compose 파일을 별도로 구성한다.

## 3. 연결 확인

다음 사항을 검증한다.

- Cassandra 컨테이너 정상 실행
- Cassandra 노드 Ready 상태
- cqlsh 접속 성공
- Host에서 localhost:9042 접근 가능
- Relay Server 실행 환경에서 Cassandra 접속 가능

## 4. 초기화 정책

Keyspace 및 애플리케이션 테이블은 이후 Cassandra SchemaManager가 관리하도록 한다.

동일한 DDL을 Docker 초기화 스크립트와 애플리케이션 양쪽에 중복 정의하지 않는다.

로컬 단일 노드이므로 개발용 Replication Factor는 1로 설정한다.

## 5. 결과물

docs/cassandra-migration/00-local-cassandra.md

포함 사항:

- 설치 및 실행 환경
- Cassandra 이미지 버전
- Docker Compose 파일 위치
- 컨테이너 실행 및 중지 명령
- 데이터 Volume 위치
- 접속 정보
- 연결 테스트 결과
- 문제 발생 시 확인 방법

기존 Relay Server의 코드는 수정하지 않는다.
