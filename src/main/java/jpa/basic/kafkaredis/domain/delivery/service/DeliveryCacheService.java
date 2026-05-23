package jpa.basic.kafkaredis.domain.delivery.service;

import jpa.basic.kafkaredis.common.entity.Delivery;
import jpa.basic.kafkaredis.common.enums.DeliveryStatus;
import jpa.basic.kafkaredis.domain.delivery.model.response.DeliveryResponse;
import jpa.basic.kafkaredis.domain.delivery.repository.DeliveryRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;

@Slf4j
@Service
@RequiredArgsConstructor
public class DeliveryCacheService {

    private final DeliveryRepository deliveryRepository;
    private final StringRedisTemplate stringRedisTemplate;

    // 배송 상태를 DB 뿐만 아니라 캐시에도 저장
    public void cacheDelivery(Delivery delivery) {

        // Key 생성
        String key = "delivery:status:" + delivery.getId();

        // Redis에 값을 넣기
        stringRedisTemplate.opsForHash().putAll(
                key,
                Map.of(
                       "status", delivery.getDeliveryStatus().name(),
                        "orderId", delivery.getOrderId().toString(),
                        "productId", delivery.getProductId().toString(),
                        "statusUpdateAt", delivery.getStatusUpdateAt().toString()
                )
        );

        // 사용자별(userId) 배송 목록 조회
        // 가장 최신 순서로 조회
        // Key  : user_deliveries:{userId}
        // Value: deliveryId를 기준으로 값을 삽입
        // Key -> {Value : Score} 형태
        String userDeliveryKey = "user_deliveries:" + delivery.getUserId();
        double score = delivery.getStatusUpdateAt().toEpochSecond(ZoneOffset.UTC);

        stringRedisTemplate.opsForZSet()
                .add(userDeliveryKey, delivery.getId().toString(), score);

        log.info("[Delivery Redis] 캐시에 저장 완료");
    }

    // Cache 데이터를 기준으로 조회
    public List<DeliveryResponse> findUserDeliveries(Long userId) {
        String key = "user_deliveries:" + userId;

        Set<String> deliveryIds = stringRedisTemplate.opsForZSet()
                .reverseRangeByScore(key, 0, 19);

        if (deliveryIds == null || deliveryIds.isEmpty()) {
            return deliveryRepository.findTop20ByUserIdOrderByStatusUpdateAtDesc(userId)
                    .stream()
                    .map(delivery -> new DeliveryResponse(
                            delivery.getId(),
                            delivery.getOrderId(),
                            delivery.getProductId(),
                            delivery.getDeliveryStatus(),
                            delivery.getStatusUpdateAt().toString()
                    ))
                    .toList();
        }

        List<DeliveryResponse> result = deliveryIds.stream()
                .map(deliveryId -> {
                    String deliveryKey = "delivery_status:" + deliveryId;
                    Map<Object, Object> cached = stringRedisTemplate.opsForHash().entries(deliveryKey);

                    if (cached.isEmpty()) {
                        Delivery delivery = deliveryRepository.findById(Long.parseLong(deliveryId))
                                .orElseThrow();

                        return new DeliveryResponse(
                                delivery.getId(),
                                delivery.getOrderId(),
                                delivery.getProductId(),
                                delivery.getDeliveryStatus(),
                                delivery.getStatusUpdateAt().toString()
                        );
                    }

                    return new DeliveryResponse(
                            Long.valueOf(deliveryId),
                            Long.valueOf(cached.get("orderId").toString()),
                            Long.valueOf(cached.get("productId").toString()),
                            DeliveryStatus.valueOf(cached.get("status").toString()),
                            cached.get("statusUpdateAt").toString()
                    );
                })
                .toList();

        return result;
    }
}
