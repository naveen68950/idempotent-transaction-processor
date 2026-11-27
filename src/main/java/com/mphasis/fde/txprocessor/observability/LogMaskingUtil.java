package com.mphasis.fde.txprocessor.observability;

public final class LogMaskingUtil {

    private LogMaskingUtil() {
    }

    /**
     * Masks sensitive account identifiers for logs (e.g., "ACC-201" -> "ACC-***1").
     */
    public static String maskAccountId(String accountId) {
        if (accountId == null || accountId.isBlank()) {
            return "****";
        }
        if (accountId.length() <= 4) {
            return "****";
        }
        return accountId.substring(0, 4) + "***" + accountId.substring(accountId.length() - 1);
    }
}