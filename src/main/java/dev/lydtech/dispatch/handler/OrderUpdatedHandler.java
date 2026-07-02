package dev.lydtech.dispatch.handler;

import dev.lydtech.dispatch.exception.NotRetryableException;
import dev.lydtech.dispatch.exception.RetryableException;
import dev.lydtech.dispatch.message.OrderUpdated;
import dev.lydtech.dispatch.service.DispatchService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderUpdatedHandler {

    private final DispatchService dispatchService;

    @KafkaListener(
            id = "orderUpdatedConsumerClient",
            topics = "order.updated",
            groupId = "dispatch.order.updated.consumer",
            containerFactory = "orderUpdatedListenerContainerFactory"
    )

    public void listen(@Header(KafkaHeaders.RECEIVED_PARTITION) Integer partition, @Header(KafkaHeaders.RECEIVED_KEY) String key,  @Payload OrderUpdated payload) {
        log.info("Received message on order.updated topic. partition: " + partition + ", key: " + key + ", payload: " + payload);
        try {
            dispatchService.process(key, payload.getOrderId(), payload.getItem(), payload.getOnOrderCount());
        } catch (RetryableException e) {
            log.info("Retryable excpetion: " + e.getMessage());
            throw e;
        } catch (Exception e) {
            log.info("NonRetryable excpetion: " + e.getMessage());
            throw new NotRetryableException(e);
        }
    }
}
