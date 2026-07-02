package dev.lydtech.dispatch.service;

import dev.lydtech.dispatch.cassandra.ItemOrderEntity;
import dev.lydtech.dispatch.cassandra.ItemOrderRepository;
import dev.lydtech.dispatch.cassandra.OrderCreatedKey;
import dev.lydtech.dispatch.client.StockServiceClient;
import dev.lydtech.dispatch.message.DispatchPreparing;
import dev.lydtech.dispatch.message.OrderDispatched;
import dev.lydtech.dispatch.postgres.OrderBatchEntity;
import dev.lydtech.dispatch.postgres.OrderBatchKey;
import dev.lydtech.dispatch.postgres.OrderBatchRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

@Slf4j
@Service
@RequiredArgsConstructor
public class DispatchService {

    private static final String ORDER_DISPATCHED_TOPIC = "order.dispatched";
    private static final String DISPATCH_TRACKING_TOPIC = "dispatch.tracking";

    private static final String STATUS_CREATED = "created";
    private static final String STATUS_DISPATCHED = "dispatched";

    private static final String ITEM_TYPE_C = "C";
    private static final String ORDER_BATCH_STATUS_INIT = "init";
    private static final String ORDER_BATCH_LAST_UPD_USER = "dispatch";

    private static final UUID APPLICATOIN_ID = UUID.randomUUID();

    private final KafkaTemplate<String, Object> kafkaProducer;

    private final StockServiceClient stockServiceClient;

    private final ItemOrderRepository itemOrderRepository;

    private final OrderBatchRepository orderBatchRepository;

    public void process(String key, UUID orderId, String item, Integer onOrderCount) throws ExecutionException, InterruptedException {
        ItemOrderEntity itemOrder = itemOrderRepository.findById(new OrderCreatedKey(item, orderId.toString())).orElse(null);

        if (itemOrder == null) {
            log.warn("No item_order record found, orderId: {}, item: {}", orderId, item);
            return;
        }

        if (STATUS_DISPATCHED.equals(itemOrder.getStatus())) {
            log.info("Order already dispatched, orderId: {}, item: {} - nothing to do", orderId, item);
            return;
        }

        if (ITEM_TYPE_C.equals(itemOrder.getOrderType())) {
            registerOrderBatch(item, orderId);
        }

        if (!STATUS_CREATED.equals(itemOrder.getStatus())) {
            log.warn("Unexpected item_order status: {}, orderId: {}, item: {} - nothing to do", itemOrder.getStatus(), orderId, item);
            return;
        }

        itemOrder.setStatus(STATUS_DISPATCHED);
        itemOrder.setLastUpdTs(Instant.now());
        itemOrderRepository.save(itemOrder);
        log.info("Updated item_order status to dispatched, orderId: {}, item: {}", orderId, item);

        dispatchOrder(key, orderId, item);
    }

    private void registerOrderBatch(String item, UUID orderId) {
        OrderBatchKey orderBatchKey = new OrderBatchKey(item, orderId.toString());
        if (orderBatchRepository.existsById(orderBatchKey)) {
            return;
        }

        OrderBatchEntity orderBatch = OrderBatchEntity.builder()
                .itemId(item)
                .orderId(orderId.toString())
                .lastUpdUser(ORDER_BATCH_LAST_UPD_USER)
                .lastUpdTs(LocalDateTime.now())
                .orderStatus(ORDER_BATCH_STATUS_INIT)
                .build();
        orderBatchRepository.save(orderBatch);
        log.info("Inserted order_batch record, item: {}, orderId: {}", item, orderId);
    }

    private void dispatchOrder(String key, UUID orderId, String item) throws ExecutionException, InterruptedException {
//        String available = stockServiceClient.checkAvailability(item);
        String available = "True";

        if (Boolean.valueOf(available)) {
            DispatchPreparing dispatchPreparing = DispatchPreparing.builder()
                    .orderId(orderId)
                    .build();
            kafkaProducer.send(DISPATCH_TRACKING_TOPIC, key, dispatchPreparing).get();
            log.info("Sent message to: " + DISPATCH_TRACKING_TOPIC + " topic " + " . key: " + key + ", OrderId: " + orderId + " ,processedById: " + APPLICATOIN_ID);


            OrderDispatched orderDispatched = OrderDispatched.builder()
                    .orderId(orderId)
                    .processedById(APPLICATOIN_ID)
                    .notes("Dispatched: " + item)
                    .build();
            kafkaProducer.send(ORDER_DISPATCHED_TOPIC, key, orderDispatched).get();
            log.info("Sent message to: " + ORDER_DISPATCHED_TOPIC + " topic " + " . key: " + key + ", OrderId: " + orderId + " ,processedById: " + APPLICATOIN_ID);
        } else {
            log.info("NOT PROCESSED >>> Item: " + item + " is unavailable");
        }

    }
}
