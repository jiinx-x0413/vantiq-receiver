# STATUS: relay to Isaac Sim integration

Stage: final review pushed. Both repos landed on origin/main.

## Done

- Git state checked. Isaac on `main` plus six local commits plus an
  uncommitted working tree (review fixes). Relay `2c967cb` plus one
  local review-fix commit plus untracked docs and generation config.
- `00-repository-map.md` through `08-e2e-verification.md`: prior stages.
- `09-final-review.md`: this stage, written in this directory.
- Remote `origin/main` added `data/sensor-data/` and
  `data/event-policies/` mid-program. Recorded in the 04 addendum:
  parallel specs, no duplication with the generation config, signal
  names differ and need a future mapping.
- Two reviewers examined the relay diff and the isaac diff with no
  praise allowed. Findings triaged into act, note, and dismiss with
  reasons in the review doc.
- Blast-radius facts verified by running code: no leftover callers
  of removed helpers, telemetry stats stay additive, registry swap
  order confirmed at both call sites.
- Safe fixes applied and green: strategy single source, enabled
  filter, facade hygiene, config message wording, chartId keep on
  explicit selection, seq-reset rebase, order-preserving downsample,
  bandTol removal, stale docstring, dead imports.
- Full suite: relay 99 passed, isaac 128 passed, node harness all
  five checks true. Pre-existing `test_local_web` ignore untouched.

## Measured and verified this stage

- No improvement numbers claimed. Live comparison stays BLOCKED.
- Single samples with limiters stated in section 4 of the review.
- 13 test files touched by the tight-id contract, intent preserved.
- Extension swap and browser rendering verified by reading only,
  marked unproven on live surfaces.

## Not done (out of scope or blocked)

- No live runs. Product server, Kit, and browser need Windows.
- `generation.yaml` committed with the service. Fresh clones work
  from a clean checkout plus the documented `.env` values.
- No inbox producer exists. The lane is verified but idle.
- No USD writes from relay data, per the structural decision.

## Pending operator actions

1. Check the Windows side: Kit and the product server never answered
   during this program.
2. Run the baseline poll bracket and the scene-reload smoke test.
3. Run the Windows runbook profiles and compare.
4. Review `04-config-design.md` and confirm YAML as the future
   authoring source.
