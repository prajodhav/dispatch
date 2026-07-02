package dev.lydtech.dispatch.postgres;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Entity
@Table(name = "order_batch", schema = "app")
@IdClass(OrderBatchKey.class)
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class OrderBatchEntity {

    @Id
    @Column(name = "item_id")
    private String itemId;

    @Id
    @Column(name = "order_id")
    private String orderId;

    @Column(name = "last_upd_user")
    private String lastUpdUser;

    @Column(name = "last_upd_ts")
    private LocalDateTime lastUpdTs;

    @Column(name = "order_status")
    private String orderStatus;
}
