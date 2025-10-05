package com.example.cloud.event.spring_events.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.File;
import java.io.IOException;
import java.util.*;
import java.util.stream.Collectors;
import org.springframework.core.io.Resource;

import org.springframework.core.io.ClassPathResource;

public final class AsyncApiSpec {
  private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory());
  private static final ObjectMapper JSON = new ObjectMapper();

  private final JsonNode root;

  private AsyncApiSpec(JsonNode root) {
    this.root = root;
  }

  public static AsyncApiSpec load(String path) {
    try {
        return new AsyncApiSpec(YAML.readTree(new File(path)));
    } catch (IOException e) {
      throw new RuntimeException("Failed to load AsyncAPI spec from " + path, e);
    }
  }

  /** All channels with a subscribe operation (consumer topics). */
  public List<String> subscribeTopics() {
    JsonNode channels = root.path("channels");
    List<String> out = new ArrayList<>();
    channels.fieldNames().forEachRemaining(name -> {
      JsonNode ch = channels.get(name);
      if (ch.has("subscribe"))
        out.add(name);
    });
    return out;
  }

  /** All channels with a publish operation (producer topics). */
  public List<String> publishTopics() {
    JsonNode channels = root.path("channels");
    List<String> out = new ArrayList<>();
    channels.fieldNames().forEachRemaining(name -> {
      JsonNode ch = channels.get(name);
      if (ch.has("publish"))
        out.add(name);
    });
    return out;
  }

  /** Kafka partitions for a channel (defaults to 1 if not specified). */
  public int partitions(String channel) {
    JsonNode n = root.path("channels").path(channel).path("bindings").path("kafka").path("partitions");
    return n.isInt() ? n.asInt() : 1;
  }

  /**
   * Retention in ms if specified under topicConfiguration. -1 means unknown/not
   * set.
   */
  public long retentionMs(String channel) {
    JsonNode n = root.path("channels").path(channel)
        .path("bindings").path("kafka").path("topicConfiguration").path("retention.ms");
    return n.isNumber() ? n.asLong() : -1L;
  }

  /**
   * PII fields (x-pii) for a payload schema name under components/schemas.
   * e.g., "OrderCreated" -> ["customerId","customerEmail"]
   */
  public Set<String> piiFields(String schemaName) {
    JsonNode props = root.path("components").path("schemas").path(schemaName).path("properties");
    if (!props.isObject())
      return Set.of();
    Set<String> fields = new HashSet<>();
    props.fieldNames().forEachRemaining(fn -> {
      JsonNode def = props.get(fn);
      if (def.has("x-pii"))
        fields.add(fn);
    });
    return fields;
  }

  /**
   * Heuristic: which subscribe topics are structured CloudEvents?
   * We check for a header 'content-type' == application/cloudevents+json in
   * message headers.
   */
  public Set<String> structuredCeSubscribeTopics() {
    JsonNode channels = root.path("channels");
    Set<String> out = new HashSet<>();
    channels.fieldNames().forEachRemaining(name -> {
      JsonNode sub = channels.path(name).path("subscribe");
      JsonNode headers = sub.path("message").path("headers");
      if (headers.path("type").asText("").equals("object")) {
        JsonNode ct = headers.path("properties").path("content-type").path("enum");
        if (ct.isArray()) {
          for (JsonNode v : ct) {
            if (v.asText("").startsWith("application/cloudevents+json")) {
              out.add(name);
              break;
            }
          }
        }
      }
    });
    return out;
  }

  /** For convenience in apps: subscribe topics split by CE mode. */
  public Topics toTopics() {
    var subs = new HashSet<>(subscribeTopics());
    var structured = structuredCeSubscribeTopics();
    var binary = subs.stream().filter(t -> !structured.contains(t))
        .collect(Collectors.toCollection(LinkedHashSet::new));
    return new Topics(binary, structured, new LinkedHashSet<>(publishTopics()));
  }

  public record Topics(Set<String> binarySubs, Set<String> structuredSubs, Set<String> publishTopics) {
  }
}
