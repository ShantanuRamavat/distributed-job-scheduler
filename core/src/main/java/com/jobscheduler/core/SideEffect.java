package com.jobscheduler.core;

import com.fasterxml.jackson.databind.JsonNode;

/** A side effect a handler wants recorded; written in the same fenced transaction as the result. */
public record SideEffect(String kind, JsonNode data) {
}
