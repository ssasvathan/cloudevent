package com.example.cloud.event.spring_events.streams;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;

import com.example.cloud.event.spring_events.utils.AsyncApiSpec;

public final class TopicBootstrapper implements AutoCloseable {
  private final Admin admin;
  private final AsyncApiSpec spec;

  public TopicBootstrapper(String bootstrapServers, AsyncApiSpec spec) {
    Properties p = new Properties();
    p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    this.admin = Admin.create(p);
    this.spec = spec;
  }

  public void ensureAllChannelsExist() throws ExecutionException, InterruptedException {
    Set<String> desired = new LinkedHashSet<>();
    desired.addAll(spec.publishTopics());
    desired.addAll(spec.subscribeTopics());

    Set<String> existing = admin.listTopics().names().get();
    List<NewTopic> toCreate = new ArrayList<>();
    for (String t : desired) {
      if (!existing.contains(t)) {
        int parts = spec.partitions(t);
        NewTopic nt = new NewTopic(t, parts, (short)1);
        toCreate.add(nt);
      }
    }
    if (!toCreate.isEmpty()) {
      admin.createTopics(toCreate).all().get();
    }
    // Retention tuning could be applied here with IncrementalAlterConfigs if you want to match topicConfiguration.retention.ms.
  }

  @Override
  public void close() { admin.close(Duration.ofSeconds(2)); }
}
