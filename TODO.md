# Homematic IP Cloud throttling hardening

Implementation checklist for the fork branch `feat/shared-cloud-throttle-coordinator`.

## Implemented in this branch

- [x] Replace independent default per-connection REST buckets with a shared request coordinator.
- [x] Scope coordinators by an explicit, stable `egress_id`. Clients using the same egress ID share a budget and cooldown; different IDs are isolated.
- [x] Expose optional `egress_id` through both `Home.init()` and `AsyncHome.init_async()` so integrations can select a route coordinator without constructing a context manually.
- [x] Keep the legacy default coordinator when callers do not provide an egress ID.
- [x] Apply the shared budget to asynchronous and synchronous cloud host lookup requests.
- [x] Apply the same egress coordinator to REST 429 responses.
- [x] Scope post-429 state-refresh retry waits to the connection's own egress ID.
- [x] Apply the same egress coordinator to WebSocket reconnect handshakes and count handshakes against the request budget.
- [x] Honor standard `Retry-After` delta-seconds or HTTP-date values, falling back to 900 seconds when absent or invalid and capping extreme values at 24 hours.
- [x] Ensure a later 429 extends, but never shortens, an active cooldown.
- [x] Preserve fractional token refill time and use monotonic time for rate calculations.
- [x] Keep custom REST limiter settings isolated for backwards compatibility.
- [x] Scope the post-429 state-refresh retry wait to the connection context's `egress_id`, so independent egress routes do not block one another.
- [x] Avoid stacking exponential backoff on top of an already-recorded 429 cooldown; the retry loop now waits on the shared deadline once.
- [x] Avoid logging arbitrary response headers on HTTP 429; log only the `Retry-After` value and cover this with a regression test.
- [x] Update the pre-existing REST 429 test to assert the new restricted `Retry-After` log format instead of the removed full-header dump.
- [x] Add focused tests for coordinator sharing/isolation, fractional refill, cooldown extension, Retry-After parsing, lookup 429 handling, retry egress selection, WebSocket handshake 429 handling, safe 429 logging, bounded `Retry-After` parsing, and forwarding `egress_id` through `Home.init()`.
- [x] Extend the existing CI workflow for Python 3.12/3.13/3.14, Ruff, pip-audit dependency vulnerability scanning, and the complete pytest suite.
- [x] Consolidate the duplicate CI workflows into the existing test workflow, covering pull requests and pushes to the default branch with one test matrix.
- [x] Add scheduled CodeQL v4 analysis for Python with least-privilege workflow permissions.
- [x] Pin third-party GitHub Actions to full commit SHAs and retain version comments for Dependabot updates.
- [x] Add a scheduled `zizmor --pedantic` workflow for GitHub Actions security analysis using pinned security-tool dependencies. The first audit exposed overly broad workflow permissions, missing concurrency limits and unnamed jobs; those findings have been corrected.
- [x] Auto-merge only Dependabot patch/minor updates for GitHub Actions and selected test/lint/security tools after all checks pass, at least one check is reported, and the PR head SHA is revalidated. Runtime dependency updates and major upgrades still require review.
- [x] Disable persisted checkout credentials and restrict package publishing to published release events.
- [x] Run `pip-audit` in the release workflow before package publishing.
- [x] Automatically delete same-repository head branches after their pull requests are merged; never delete fork branches or the default branch.
- [x] Increase Dependabot checks from monthly to weekly and add a seven-day cooldown for version updates.

## Validation status

- GitHub Actions CI now runs on Python 3.12, 3.13 and 3.14. The latest PR run passed Ruff and the complete pytest matrix on all three versions; dependency audits passed in CI and the dedicated security workflow.
- CI exposed two stale mocks in `test_connection_url_resolver.py`: the response mocks did not define `status_code`, which the new 429 handling correctly inspects. Both fixtures now set the expected status (502 and 200).
- Review of the WebSocket 429 regression test found its `MagicMock` context supplied a mock-valued `egress_id`; it now explicitly exercises the backwards-compatible default coordinator. Its mocked sleep also clears the simulated cooldown so the retry loop can progress without real waiting.
- The lookup and WebSocket fixture corrections are committed. The public initialization API and `egress_id` documentation are committed. The `Retry-After` parser rejects non-standard numeric strings and caps delta-seconds and HTTP-date values at 24 hours, including oversized integer inputs. The full suite passes 444 tests on Python 3.12, 3.13 and 3.14 with 94% coverage; Ruff, pip-audit, Zizmor and CodeQL also pass in the latest successful PR workflows. The WebSocket mocked cooldown loop and monotonic-time assertion are fixed.
- The consolidated CI workflow uses `--maxfail=2` so failures are surfaced quickly and avoids running the same test suite twice.
- Local execution: not performed in this environment. CI results are authoritative for the recorded test pass.

## Remaining validation and integration work

- [x] Add a regression test proving `get_current_state_async_with_retry` consults only its own egress coordinator. Passed in the full Python test matrix.
- [x] Add a recovery regression test proving a recorded 429 cooldown is not followed by a second, redundant exponential-backoff sleep. Passed in the full Python test matrix.
- [x] Run the complete test suite and Ruff lint on this branch; all three Python versions passed in GitHub Actions.
- [x] Resolve the two pytest failures caused by missing `status_code` attributes in mocked lookup responses; the corrected fixtures pass in the full test matrix.
- [x] Confirm the complete suite passes on Python 3.12, 3.13 and 3.14.
- [ ] Verify repository branch protection requires the CI checks before relying on Dependabot auto-merge. The auto-merge workflow independently waits for checks and revalidates the PR head SHA, but repository branch protection could not be inspected with the connected GitHub integration.
- [x] Add and execute a mocked aiohttp `WSServerHandshakeError` test for the WebSocket handshake 429 path, including `Retry-After`; covered by the successful full test matrix.
- [x] Add forward-compatible `egress_id` propagation in the Home Assistant WARP integration PR #10: stable gateway-host-based ID for WARP contexts, default coordinator for direct contexts, and propagation through host relookup and the custom WebSocket path. CI installed this exact library commit and passed all 31 integration tests against it with no skips. The production manifest remains on the released dependency until the library fork is accepted.
- [x] Add a state-refresh regression test proving a 429 on another egress does not delay this context, while a 429 on its own egress does.
- [x] Add an integration test proving two `RateLimitedRestConnection` instances with HAP contexts on the same egress share a recorded cooldown while a different egress remains unblocked.
- [x] Validate cancellation while async callers wait for tokens or cooldown, and verify WebSocket shutdown cancels a reconnect task blocked on cooldown. All three new regression tests pass in the 444-test matrix on Python 3.12, 3.13 and 3.14.
- [ ] Complete the upstream rebase/synchronization and submit generic, independently useful changes upstream where appropriate. Reviewed the two upstream commits missing from fork `master`: the merge commit for #779 and its implementation commit. Ported the implementation (`supportedOptionalFeatures` on `FunctionalChannel`) plus its regression assertions and changelog entry onto this feature branch. Full history rebase remains deferred because the feature branch carries substantial fork-specific history; no history rewrite has been performed.
- [ ] Validate on Home Assistant OS with the actual WARP routing topology before replacing the released dependency. CI does not generate live Homematic Cloud traffic.

## Explicit limitations and safety constraints

- Cross-process or cross-host coordination is not implemented. The registry is process-local. Multiple hosts sharing one NAT/WARP public IP still need a shared external coordinator (for example Redis or a local gateway service).
- REST actions are never automatically replayed after a 429. Edge-triggered actions may not be idempotent.
- The implementation does not assume Homematic provides `Retry-After`; it uses the header only when an actual response includes a valid value.
- Do not send live-cloud requests solely to provoke a 429 during validation.

### 2026-12-24: upstream compatibility review

- Reviewed the two commits by which upstream `master` advanced beyond the fork base. The functional change reads `supportedOptionalFeatures` from every channel payload and exposes it as a dictionary.
- Ported that change onto this feature branch, including a regression assertion for the HmIP-ESI-I water/gas optional-feature flags and a changelog entry. This avoids dropping the latest upstream functional change while keeping the egress/throttling patch intact.
- CI for the new head is running. This is a targeted upstream synchronization, not a full rebase or upstream submission.

## Design notes

- `egress_id` is an opaque caller-supplied key. All clients that share one public egress must use the same value.
- The default `None` value maps to the legacy process-wide default coordinator for backwards compatibility.
- The 900-second fallback remains a conservative existing policy, not a measured server guarantee.
