package com.example.cloud.event.spring_events.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.util.Set;

public final class PiiMasker {
  private static final ObjectMapper M = new ObjectMapper();
  private static volatile Set<String> PII_FIELDS = Set.of();
  private static final String MASK = "***";

  public static void setPiiFields(Set<String> fields) { PII_FIELDS = Set.copyOf(fields); }

  public static String maskToString(byte[] jsonBytes) {
    try {
      JsonNode n = M.readTree(jsonBytes);
      if (n.isObject()) maskObject((ObjectNode) n);
      return M.writeValueAsString(n);
    } catch (Exception e) {
      return new String(jsonBytes, StandardCharsets.UTF_8);
    }
  }

  private static void maskObject(ObjectNode obj) {
    obj.fieldNames().forEachRemaining(fn -> {
      JsonNode child = obj.get(fn);
      if (PII_FIELDS.contains(fn)) obj.put(fn, MASK);
      else if (child.isObject()) maskObject((ObjectNode) child);
    });
  }

  private PiiMasker() {}
}

