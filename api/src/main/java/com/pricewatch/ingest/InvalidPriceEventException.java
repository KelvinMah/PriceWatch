package com.pricewatch.ingest;

/** A message that can never be processed successfully. Not retried; routed to the DLT. */
public class InvalidPriceEventException extends RuntimeException {
    public InvalidPriceEventException(String message) {
        super(message);
    }

    public InvalidPriceEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
