package jpa.basic.kafkaredis.domain.delivery.model.response;

import jpa.basic.kafkaredis.common.enums.DeliveryStatus;
import lombok.AllArgsConstructor;
import lombok.Getter;

@Getter
@AllArgsConstructor
public class DeliveryResponse {

    private Long deliveryId;
    private Long orderId;
    private Long productId;
    private DeliveryStatus status;
    private String statusUpdateAt;
}
