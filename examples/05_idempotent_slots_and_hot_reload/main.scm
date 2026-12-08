;; Example 05: Idempotent named slots (hot-reload semantics) & slot rebinding
;; Covers: idempotent net-server-start! and net-client-connect!,
;;         symbol vs string slot names, rebinding a slot to a new target,
;;         net-has-slot?, net-local-addr, net-close!

(define (assert-true cond msg)
  (when (not cond)
    (error! (string-append "ASSERT FAILED: " msg))))

(define (pump ticks)
  (let loop ([i 0])
    (when (< i ticks)
      (net-poll-all! 0.016)
      (net-sleep-ms 5)
      (loop (+ i 1)))))

(define (wait-connected cli)
  (let loop ([i 0])
    (cond
      [(net-connected? cli) #t]
      [(>= i 200) (error! "TIMEOUT connecting client")]
      [else (net-poll-all! 0.016) (net-sleep-ms 5) (loop (+ i 1))])))

;; Slot names can be symbols or strings
(define srv (net-server-start! 'main-srv "127.0.0.1:0" 16))
(define addr1 (net-local-addr srv))
(define cli (net-client-connect! 'main-cli addr1 77))
(wait-connected cli)
(net-entity-set! srv "stage" "level" 3)
(pump 10)
(assert-true (equal? (net-entity-get cli "stage" "level") 3) "initial sync level=3")

;; Calling start/connect again with the same slot & config reuses the active sockets
;; (exact behavior during scheme_3d hot-reload — no EADDRINUSE, no disconnect!)
(net-server-start! "main-srv" "127.0.0.1:0" 16)
(net-client-connect! "main-cli" addr1 77)
(assert-true (equal? (net-local-addr "main-srv") addr1) "server kept the same UDP port")
(assert-true (net-connected? "main-cli") "client stayed connected")
(assert-true (equal? (net-entity-get "main-cli" "stage" "level") 3) "replicated state preserved")

;; Start a second server and rebind the same client slot to the new server address
(define srv2 (net-server-start! "backup-srv" "127.0.0.1:0" 16))
(define addr2 (net-local-addr srv2))
(net-entity-set! srv2 "stage" "level" 99)

;; Re-connecting the same slot to a different address automatically closes old and connects new
(net-client-connect! "main-cli" addr2 77)
(wait-connected "main-cli")
(pump 10)
(assert-true (equal? (net-entity-get "main-cli" "stage" "level") 99) "rebound client synced with srv2")

(net-close-all!)
(displayln "[05_idempotent_slots_and_hot_reload] PASS")
