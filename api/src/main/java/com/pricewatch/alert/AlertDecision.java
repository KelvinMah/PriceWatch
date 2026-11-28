package com.pricewatch.alert;

import com.pricewatch.domain.AlertType;

public record AlertDecision(AlertType type, String message) {}
