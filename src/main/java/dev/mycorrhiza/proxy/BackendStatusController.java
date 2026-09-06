package dev.mycorrhiza.proxy;

import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@Profile("proxy")
public class BackendStatusController {
    private final BackendPool pool;
    public BackendStatusController(BackendPool pool) { this.pool = pool; }

    // Только локальная лаборатория: адреса, prompts и ответы в статус не включаем.
    @GetMapping("/lab/backends")
    public BackendPool.Snapshot backends() { return pool.snapshot(); }
}
