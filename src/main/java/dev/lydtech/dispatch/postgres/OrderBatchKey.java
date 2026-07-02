package dev.lydtech.dispatch.postgres;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderBatchKey implements Serializable {

    private String itemId;

    private String orderId;
}
