package dev.lydtech.dispatch.cassandra;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.cassandra.core.mapping.Column;
import org.springframework.data.cassandra.core.mapping.PrimaryKey;
import org.springframework.data.cassandra.core.mapping.Table;

import java.time.Instant;

@Table("item_order")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class ItemOrderEntity {

    @PrimaryKey
    private OrderCreatedKey key;

    private String status;

    @Column("order_type")
    private String orderType;

    @Column("on_order_count")
    private Integer onOrderCount;

    @Column("create_ts")
    private Instant createTs;

    @Column("last_upd_ts")
    private Instant lastUpdTs;
}
