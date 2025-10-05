package com.example.cloud.event.spring_events.streams;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import io.cloudevents.CloudEvent;
import lombok.extern.slf4j.Slf4j;

import com.example.cloud.event.spring_events.utils.PiiMasker;

@Component
@Slf4j
public class OrderConsumer {

  @KafkaListener(topics = "#{@topicProvider.subscribeTopics}", containerFactory = "kafkaListenerContainerFactory")
  public void orderListner(ConsumerRecord<String, CloudEvent> rec,
      @Header(org.springframework.kafka.support.KafkaHeaders.RECEIVED_TOPIC) String topic) {

    CloudEvent e = rec.value();

    boolean structured = hasContentType(rec, "application/cloudevents+json");
    String type = e.getType();
    String id = e.getId();
    String subject = e.getSubject();

    String masked = (e.getData() != null)
        ? PiiMasker.maskToString(e.getData().toBytes())
        : "";

    log.info("Consumed topic={} partition={} offset={} mode={} type={} id={} subject={}",
        topic, rec.partition(), rec.offset(), structured ? "structured" : "binary", type, id, subject);

    if (!masked.isEmpty()) {
      log.info("  data={}", masked);
    }
  }

  private boolean hasContentType(ConsumerRecord<String, CloudEvent> rec, String prefix) {
    for (org.apache.kafka.common.header.Header h : rec.headers().headers("content-type")) {
      String v = new String(h.value(), StandardCharsets.UTF_8);
      if (v.startsWith(prefix))
        return true;
    }
    return false;
  }
}
