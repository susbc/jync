package com.qqmu.jync.repository;

/** The two dashboard counters returned by a single aggregate over a history table. */
public record ActivityTotals(Long changes, Long rows) {
}
