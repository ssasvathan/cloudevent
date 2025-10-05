package com.example.cloud.event.spring_events.utils;

import java.security.SecureRandom;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;

public final class TraceUtil {
  private static final SecureRandom RNG = new SecureRandom();

  /** Returns a W3C traceparent like: 00-<32 hex traceId>-<16 hex spanId>-01 */
  public static String generateTraceparent() {
    byte[] traceIdBytes = new byte[16]; // 16 bytes = 32 hex chars
    RNG.nextBytes(traceIdBytes);
    if (allZero(traceIdBytes)) traceIdBytes[0] = 1; // must not be all zeros

    byte[] spanIdBytes = new byte[8];  // 8 bytes = 16 hex chars
    RNG.nextBytes(spanIdBytes);
    if (allZero(spanIdBytes)) spanIdBytes[0] = 1;

    String traceId = toHex(traceIdBytes);
    String spanId = toHex(spanIdBytes);
    String flags = "01"; // sampled
    return "00-" + traceId + "-" + spanId + "-" + flags;
  }

  private static boolean allZero(byte[] a) {
    for (byte b : a) if (b != 0) return false;
    return true;
  }

  private static String toHex(byte[] bytes) {
    char[] out = new char[bytes.length * 2];
    char[] digits = "0123456789abcdef".toCharArray();
    for (int i = 0; i < bytes.length; i++) {
      int v = bytes[i] & 0xFF;
      out[i * 2] = digits[v >>> 4];
      out[i * 2 + 1] = digits[v & 0x0F];
    }
    return new String(out);
  }

  private TraceUtil() {}

  public static String currentTraceparent() {
    Span currentSpan = Span.current();
    SpanContext sc = currentSpan.getSpanContext();

    if (sc != null && sc.isValid()) {
      String flags = sc.isSampled() ? "01" : "00";
      return "00-" + sc.getTraceId() + "-" + sc.getSpanId() + "-" + flags;
    }
    // Fallback to pure Java generator:
    return TraceUtil.currentTraceparent();
  }
}