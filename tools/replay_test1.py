"""12.1절 오프라인 자체채점용: signals 파일 → 시험1 엔진 → out/ 기록.

사용법 (리포지토리 루트에서):
  .venv\\Scripts\\python.exe tools/replay_test1.py --signals <signals.jsonl> \
      --manifest <manifest.json> --out out/R-T3

출력: out/events.jsonl, out/bundles.jsonl, out/run.json (manifest 복사)
그 뒤 JSFLUX 전달본으로 채점:
  python -B mock-sender/mocksender2/judge2.py compare --expected ... --actual out/... 
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.services.receiver2.engine import Test1Engine  # noqa: E402
from app.services.receiver2.reference.bucket import summarize  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--signals", required=True)
    ap.add_argument("--manifest", required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    sig_path = Path(args.signals)
    man = json.loads(Path(args.manifest).read_text(encoding="utf-8-sig"))
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    run_id = man.get("RunId")
    t0 = man.get("T0")
    # TEnd는 manifest에 없고 signals의 최대 원본시각을 쓴다 (replay와 동일)
    last_src = None
    first_pass = []
    with open(sig_path, "rb") as f:
        for raw in f:
            if not raw.strip():
                continue
            msg = json.loads(raw)
            first_pass.append(msg)
            src = msg["Body"]["Node"]["SourceTimestamp"]
            if last_src is None or src > last_src:
                last_src = src
    t_end = last_src

    events: list = []
    bundles: list = []

    def _on_bundle(report: dict) -> None:
        bundles.append(summarize(report, include_runtime=True))

    def _on_event(event: dict) -> None:
        events.append(event)

    engine = Test1Engine(run_id, t0, t_end, on_bundle=_on_bundle, on_event=_on_event)

    # 12.1절: ArrivedAtOffsetMs 있으면 수신시계=T0+offset 순서, 없으면 줄 순서대로
    # 수신시계는 원본시각으로 둔다.
    explicit = any("ArrivedAtOffsetMs" in m for m in first_pass)
    if explicit:
        from app.services.receiver2.reference.messages2 import epoch_ms
        base = engine.bucket.t0
        ordered = sorted(
            enumerate(first_pass),
            key=lambda p: (base + p[1]["ArrivedAtOffsetMs"] if "ArrivedAtOffsetMs" in p[1]
                           else epoch_ms(p[1]["Body"]["Node"]["SourceTimestamp"]), p[0]),
        )
        seq = [m for _, m in ordered]
    else:
        seq = first_pass

    for msg in seq:
        engine.feed_envelope(msg)
    engine.finish()

    with open(out / "events.jsonl", "w", encoding="utf-8") as f:
        for e in events:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
    with open(out / "bundles.jsonl", "w", encoding="utf-8") as f:
        for b in bundles:
            f.write(json.dumps(b, ensure_ascii=False) + "\n")
    with open(out / "run.json", "w", encoding="utf-8") as f:
        json.dump(man, f, ensure_ascii=False, indent=2)
        f.write("\n")
    print(f"events={len(events)} bundles={len(bundles)} "
          f"duplicates={engine.duplicates} late={engine.late}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
