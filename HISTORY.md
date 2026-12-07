# Release History

## 0.9.57 (2026-12-07)

**Feature**

- switch V1 request signature algorithm from `hmac-sha1` to `hmac-sha256`.

## 0.9.56 (2026-12-02)

**Fixing**

- declare existing index configuration attributes in the type stubs so type checkers can resolve fields such as `scan_index`, `line_config`, `key_config_list`, and `index_type`.

## 0.9.55 (2026-11-26)

**Fixing**

- fix ETL configuration parser imports on Python 3.14 and preserve literal validation on older Python versions.

## 0.9.54 (2026-11-26)

**Feature**

- support Protobuf 3.20.3 through 7.x on Python 3 by selecting generated bindings for the installed Protobuf major version.

## 0.9.53 (2026-10-26)

**Feature**

- support position_index and default_phrase_query in index creation, updates and responses, including type hints and setters. Both options default to None and are omitted from requests; explicit False is preserved so default phrase queries can be disabled. Enabling default_phrase_query requires position_index=True.

## 0.9.52 (2026-09-15)

**Feature**

- support auto_text_keys in index creation, updates and responses, with auto_key_detect defaulting to False and auto_text_keys to an empty list. Disabling auto discovery retains the existing auto_text_keys unless explicitly cleared. Updates replace the full auto_text_keys list; preserve existing fields when changing other index settings.

- keys in auto_text_keys are treated as automatically discovered text field indexes with statistical analysis enabled; tokenization and case sensitivity inherit the full-text index settings.

## 0.9.51 (2026-09-07)

**Breaking Changes**

- create_metric_store now creates MetricStore V2 by using the labels type for __labels__ in the default prom substore.

## 0.9.43 (2026-02-04)

**Breaking Changes**

- create_logstore dose not support custom telemetryType anymore except 'Metrics', 'None' or ''


## 0.9.42 (2026-01-15)

**Feature**

- support auto_key_detect in index line config

## 0.9.41 (2026-01-13)

**Feature**

- add extend_path in init.py to support namespace packages

## 0.9.40 (2026-01-07)

**Feature**

- support multimodal configuration api

## 0.9.39 (2025-12-30)

**Feature**

- support object api

## 0.9.37 (2025-11-27)

**Feature**

- index config support scan_index

## 0.9.36 (2025-11-13)

**Breaking Changes**

Fix: Adapt to [LogItem](aliyun/log/logitem.py) breaking change from v0.8.10

Updates code to reflect the new LogItem signature, where the
`nano_time_part` argument moved from the 3rd to the 4th position.

## 0.9.35 (2025-11-05)

**Feature**

- support logtail pipeline config api

## 0.9.34 (2025-10-29)

**Feature**

- consumer support preprocess and json processor

## 0.9.31 (2025-08-15)

**Feature**

- support async sql

## 0.9.29 (2025-09-03)

**Fixing**

- fix tag api hostname

## 0.9.28 (2025-08-07)

**Feature**

- support soft delete
- support spl consume processor

## 0.9.27 (2025-07-28)

**Feature**

- support copy alert and dashboard

## 0.9.26 (2025-07-18)

**Feature**

- support pg external store

## 0.9.25(2025-07-09)

**Feature**

- support storeview api

## 0.9.24 (2025-06-17)

**Feature**

- support metering mode api

## 0.9.23 (2025-06-12)

**Feature**

- support zstd compression

## 0.9.20 (2025-05-14)

**Feature**

- default use http long connection

## 0.9.16 (2025-04-19)

**Feature**

- use lz4 instead of lz4a

## 0.9.4 (2024-07-01)

**Fixing**

- fix lib lz4 detect

## 0.9.3 (2024-06-12)

**Fixing**

- fix get_log query_info_str parse error when empty

## 0.9.2 (2024-05-10)

**Feature**

- get_log use getLogStoreLogsV2 api

**Breaking Changes**

- get_log use getLogStoreLogsV2 api, there are a few breaking changes in the class GetLogsResponse.
  get_body() now returns `{"meta": {}, "data": []}` instead of `[]`, to get logs please use method `.get_logs()`.

## 0.8.10 (2023-09-21)

This version introduces some unexpected breaking changes which will be fixed in the future.

**Feature**

- support nano time when write logs

**Unexpcted Breaking Changes**

- The constructor of class LogItem.

## 0.7.2 (2021-10-25)

----------------------------
**Fixing**

- fix job type in list alert
- fix ext_info in resource apis

## 0.7.0 (2021-10-17)

----------------------------
**Implementations**

- Add resources api
- Update elasticsearch migration to use scroll
- fix version of dependencies  to keep compatible with Python 2: protobuf<=3.17.3, dateparser<=0.7.6

## 0.6.57 (2021-09-09)

----------------------------
**Implementations**

- Add executeSQl apis
- Add extra parameter power_sql in get_log/get_logs/get_log_all
- Add SQL related headers(x-log-**) on GetLogResponse

**Fixing**

- fix typo

## 0.6.48 (2020-03-20)

----------------------------
**Implementations**

- Support Elasticsearch v7.x in es_migration
- Resume break-point when restart in es_migration
- Report state logging into SLS for es_migration

**Break Change**

- Elasticsearch v6.x is no longer supported in es_migration

## 0.6.6 (2017-11-10)

----------------------------
**Implementations**

- Add support for Consumer Group

**Newly Supported Python**

- PyPy2
- PyPy3

**Fixing**

- Support case insensitive in header name via REST

## 0.6.5 (2017-10-30)

----------------------------
**Implementations**

- Add support for Python 3.x

**Supported Python**

- Python 2.6
- Python 2.7
- Python 3.3
- Python 3.4
- Python 3.5
- Python 3.6

## 0.6.4 (2017-10-25)

----------------------------
**Improvements**

- Uploaded to Pypi to support pip installation

## 0.6.0 (2015-11-16)

----------------------------
**Implementations**

- Wrap Rest API
- Implement the signature of API request
- Use format of Protocol Buffer to transfer data
- Support API defined compression style
- Support API to do batch query and data consumption
- Use exception to uncover errors

**Supported Python**

- Python 2.6
- Python 2.7

**Supported API**

- Log Service API 0.6
