package com.aliyun.odps.kafka.connect.account;

/**
 * Values of {@code account_type}. The ODPS SDK's {@code Account.AccountProvider} has no AKLESS constant, so the
 * connector keeps its own list.
 */
public enum AccountType {
    ALIYUN,
    STS,
    AKLESS
}
