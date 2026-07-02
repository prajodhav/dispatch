package dev.lydtech.dispatch.cassandra;

import org.springframework.data.cassandra.repository.CassandraRepository;

public interface ItemOrderRepository extends CassandraRepository<ItemOrderEntity, OrderCreatedKey> {
}
