---
name: mysql-unsigned-64bit-wraps
kind: limitation
affects: ">=0.4.1"
fixed_in: ""
description: Load when a MySQL BIGINT UNSIGNED or BIT(64) column shows negative numbers in the destination.
---

OLake has no unsigned 64-bit type, so BIGINT UNSIGNED and BIT(64) are stored as signed 64-bit integers.
A value of 2^63 (9223372036854775808) or more is stored as the value minus 2^64, with no error.

How to confirm: `SELECT COUNT(*) FROM <table> WHERE <column> >= 9223372036854775808` on the source is above zero.

Fix: read the value back in the query engine by adding 18446744073709551616 to the negative values, as a decimal(20,0).

PR: https://github.com/datazip-inc/olake-go/issues/1623
