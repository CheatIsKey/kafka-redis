package jpa.basic.kafkaredis.domain.payment.model.request;

import jpa.basic.kafkaredis.common.enums.Category;
import lombok.Getter;

@Getter
public class CompletePaymentRequest {

    private Long orderId;
    private Long paymentId;
    private Long productId;
    private Long userId;
    private Category category;
    private int quantity;
}
