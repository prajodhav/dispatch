package dev.lydtech.dispatch.cassandra;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.cassandra.core.cql.PrimaryKeyType;
import org.springframework.data.cassandra.core.mapping.PrimaryKeyClass;
import org.springframework.data.cassandra.core.mapping.PrimaryKeyColumn;

import java.io.Serializable;

@PrimaryKeyClass
@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderCreatedKey implements Serializable {

    @PrimaryKeyColumn(name = "item", type = PrimaryKeyType.PARTITIONED, ordinal = 0)
    private String item;

    @PrimaryKeyColumn(name = "order_id", type = PrimaryKeyType.CLUSTERED, ordinal = 1)
    private String orderId;
}
