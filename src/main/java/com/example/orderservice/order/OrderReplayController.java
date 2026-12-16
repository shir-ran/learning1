package com.example.orderservice.order;

import jakarta.validation.Valid;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@ConditionalOnProperty(name = "replay.enabled", havingValue = "true")
public class OrderReplayController {

    private final OrderReplayJob job;

    public OrderReplayController(OrderReplayJob job) {
        this.job = job;
    }

    @PostMapping("/replays/orders")
    public OrderReplayJob.Result replay(@Valid @RequestBody OrderReplayRequest request) {
        return job.run(request);
    }
    @ExceptionHandler(ResponseStatusException.class)
    ProblemDetail replayError(ResponseStatusException error) {
        return error.getBody();
    }
}
