package com.pricewatch.ingest;

public enum IngestResult {
    /** New observation stored and product state advanced. */
    APPLIED,
    /** Stored in history, but older than the product's latest observation (out-of-order delivery). */
    STORED_OUT_OF_ORDER,
    /** Event id already processed: redelivery or duplicate scrape. No-op. */
    DUPLICATE
}
