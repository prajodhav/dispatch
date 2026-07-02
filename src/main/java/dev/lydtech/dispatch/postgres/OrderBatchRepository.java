package dev.lydtech.dispatch.postgres;

import org.springframework.data.jpa.repository.JpaRepository;

public interface OrderBatchRepository extends JpaRepository<OrderBatchEntity, OrderBatchKey> {
}
