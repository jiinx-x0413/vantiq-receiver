# 참조 구현 출처 (JSFLUX 전달, 2026-12-03 묶음).
#
# - bucket.py: 설비별 1초 묶기 (사양서 5.1 + 5.6 + 부록A). VERSION 1.3.0
# - refjudge.py: 묶음 Last·상태 전이·수신 시계 CEP 판정기 (5.2~5.5). VERSION 1.2.0
# - messages2.py / catalog2.py: 참조 구현의 시간·카탈로그 헬퍼
# - ../../rules2/*.yaml: rules2.yaml, events2.yaml, relations.yaml
#   plan_hash 40239f17ee1f193ae4abdc8d1af0c2e310666c50ea40dc6cc0a6af77e5a30496
#
# 원본 경로: JSFLUX_2차_5번구현_참조구현_20261203/mock-sender/mocksender2/
# 런타임(service.py)은 이 파일들을 import하지 않는다.
# 판단 로직을 옮겨 쓸 때 이 폴더가 기준이며, 문장이 애매하면
# 참조 구현의 동작을 기준으로 한다 (사양서 5절).
# 채점 게이트: judge2.py compare 종료 코드 0 (12.1절, 14개 항목).
