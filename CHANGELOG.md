# Changelog

## 1.7.0 (2026-07-07)

* Retry now re-enqueues the task; reconcile distinguishes success / failure via a non-consuming storage probe and reports honest unknown otherwise; event capture uninstalls cleanly.
* Pinned `huey>=2.4,<3`.
* Python 3.11 is now the minimum supported version (3.10 dropped).
* Part of the coordinated 1.7.0 fleet release (unified fleet version, green lint/format/import-boundary gate).

## 1.4.0 (2026-05-02)

Initial 1.4.0 release: Huey engine adapter. Huey 2.x and 3.x, redis / sqlite / in-memory backends.
