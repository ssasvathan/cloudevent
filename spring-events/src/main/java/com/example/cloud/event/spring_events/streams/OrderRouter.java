package com.example.cloud.event.spring_events.streams;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import io.cloudevents.CloudEvent;
import lombok.extern.slf4j.Slf4j;

@Component
@Slf4j
public class OrderRouter {

  @Autowired
  private OrderProducer orderProducer;

  @KafkaListener(topics = "${order-topic}", containerFactory = "kafkaListenerContainerFactory")
  public void orderListner(ConsumerRecord<String, CloudEvent> rec,
      @Header(org.springframework.kafka.support.KafkaHeaders.RECEIVED_TOPIC) String topic,
      @Header(org.springframework.kafka.support.KafkaHeaders.GROUP_ID) String groupId) {

    log.info("Consumed message from topic={} c-group-id={} partition={} offset={} ",
        topic, groupId, rec.partition(), rec.offset());
    log.info("Routing to order topics");
    orderProducer.publish("wm.orders.buy.v1", rec.value());
    orderProducer.publish("wm.orders.sell.v1", rec.value());
  }
}
