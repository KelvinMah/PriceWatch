package com.pricewatch.alert;

import com.pricewatch.dto.AlertMessage;

/** In-process event; published to Kafka only after the creating transaction commits. */
public record AlertCreatedEvent(AlertMessage message) {}
