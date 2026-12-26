package com.gorkemuysal.food.notification;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

// Operatörün düğmesi: sağlayıcının geri geldiğini gördükten sonra basılır
@RestController
class DltController {

    private final DltReplayer replayer;

    DltController(DltReplayer replayer) {
        this.replayer = replayer;
    }

    @PostMapping("/admin/dlt/replay")
    Map<String, Integer> replay() {
        return Map.of("replayed", replayer.replay());
    }
}