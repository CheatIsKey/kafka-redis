package jpa.basic.kafkaredis.domain.delivery.controller;

import jpa.basic.kafkaredis.domain.delivery.model.response.DeliveryResponse;
import jpa.basic.kafkaredis.domain.delivery.service.DeliveryCacheService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api/delivery")
public class DeliveryController {

    private final DeliveryCacheService deliveryCacheService;

    @GetMapping
    public ResponseEntity<List<DeliveryResponse>> findUserDeliveries(@RequestParam Long userId) {
        return ResponseEntity.ok(deliveryCacheService.findUserDeliveries(userId));
    }
}
