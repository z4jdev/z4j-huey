# Changelog

## 1.13.1 (2026-12-18)

- Security: reconciliation no longer reads stored task results, so it answers
  `unknown` and the brain keeps the state it has from the task's events. A task
  whose completion event never arrived stays in its last reported state instead
  of being settled from the result store. To check such a task, read its result
  with your own Huey instance, for example `huey.result(task_id, preserve=True)`.

## 1.13.0 (2026-10-19)

- Align package version and sibling dependency floors with the coordinated 1.13.0 release. No additional adapter behavior changes in this wave.

## 1.12.1 (2026-10-05)

* Huey 3 is supported beside Huey 2 and the requirement is `huey>=2.4` with no
  upper bound. Huey 3's timeout signal is a `task.failed` with `reason:
  "timeout"`, its rate-limit signal a `task.revoked` with `reason:
  "rate_limited"`; when Huey retries either, its retrying signal is the single
  `task.retried`.
* Fixed: a retry issued from the brain never found its task (events carry the
  bare name, the lookup used the registry key); retry and submit resolve the
  exact key, then a unique bare name, and refuse an ambiguous one.
* Fixed: a task cancelled in a pre-execute hook stayed started for ever when
  it declared retries; it is closed as `task.revoked`.
* Real-consumer tests assert the exact event sequence per attempt on Huey
  2.4.0, 2.6.0 and 3.4.0. Changing the Huey major is one-way on the wire:
  drain the queue and the schedule before downgrading Huey.

## 1.12.0 (2026-10-03)

* Implement `list_dead_letters` as a fail-closed refusal: Huey has no
  first-class dead-letter store, so the `list_dead_letters` capability stays
  absent, the agent dispatcher never reaches the method, and a direct call
  raises `AdapterError` without touching the broker. This is the same
  posture as `requeue_dead_letter`.

## 1.11.0 (2026-09-10)

* Align runtime version metadata and sibling dependency floors with the coordinated 1.11.0 release.

## 1.10.0 (2026-08-28)

* Carried with the coordinated fleet release. No behaviour changed.

## 1.9.1 (2026-08-27)

* Carried with the coordinated fleet release. No adapter behaviour changed.

## 1.9.0 (2026-08-25)

* Pending-task cancellation remains available through Huey's revoke-by-id primitive. It prevents queued work from starting but cannot interrupt work that is already running.
* Huey 3 remains intentionally capped: its expanded pickled task-message shape cannot be consumed after rollback to Huey 2 while queued work remains, and its new timeout/rate-limit signals need terminal-state coverage before the engine adapter can advertise support.
* Version bumped as part of the coordinated 1.9.0 fleet release, so every package in a deployment agrees on its peers.

## 1.8.0 (2026-07-23)

* Its safe retry attestation is now carried on the exact executing session, and package floors require the coordinated 1.8.0 bare/core runtime.
* Lock-contended tasks are no longer reported as false failures, and events hand across event loops safely.
* Part of the coordinated 1.8.0 fleet release (unified fleet version, green lint/format/import-boundary gate).

## 1.7.0 (2026-07-07)

* Retry now re-enqueues the task; reconcile distinguishes success / failure via a non-consuming storage probe and reports honest unknown otherwise; event capture uninstalls cleanly.
* Pinned `huey>=2.4,<3`.
* Python 3.11 is now the minimum supported version (3.10 dropped).
* Part of the coordinated 1.7.0 fleet release (unified fleet version, green lint/format/import-boundary gate).

## 1.4.0 (2026-05-02)

Initial 1.4.0 release: Huey engine adapter. Huey 2.x and 3.x, redis / sqlite / in-memory backends.
