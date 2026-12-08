;; Example 07: Mini multiplayer arena simulation using the fixed-tick (init) / (update dt) runner
;; Run directly with: cargo run -- examples/07_multiplayer_arena_sim --tick-hz 60
;; Simulates 1 authoritative server + 3 players moving (unreliable), casting fireballs (reliable),
;; taking damage & respawning (entity replication), and kill-feed broadcasts.

(define srv #f)
(define clients (list))
(define tick 0)
(define kill-announcements 0)
(define all-joined #f)

(define (assert-true cond msg)
  (when (not cond)
    (error! (string-append "ASSERT FAILED: " msg))))

(define (player-eid cid)
  (string-append "p-" (number->string cid)))

(define (init)
  (set! srv (net-server-start! "arena-srv" "127.0.0.1:0" 16))
  (let ([addr (net-local-addr srv)])
    (set! clients
          (list (net-client-connect! "arena-p1" addr 1)
                (net-client-connect! "arena-p2" addr 2)
                (net-client-connect! "arena-p3" addr 3))))
  (net-entity-set! srv "match" "phase" "fighting")
  (displayln "[arena] initialized 1 server + 3 clients"))

(define (server-tick)
  ;; Spawn/despawn player entities
  (for-each
    (lambda (ev)
      (let ([kind (net-event-kind ev)]
            [cid (net-event-client-id ev)])
        (when (equal? kind 'connected)
          (let ([eid (player-eid cid)])
            (net-entity-set! srv eid "hp" 100)
            (net-entity-set! srv eid "kills" 0)
            (net-entity-set-fast! srv eid "pos" (vector (* cid 2.0) 0.0 0.0))))))
    (net-events srv))

  ;; Process player inputs and skills
  (for-each
    (lambda (msg)
      (let ([cid (net-msg-sender msg)]
            [topic (net-msg-topic msg)]
            [payload (net-msg-payload msg)])
        (cond
          [(equal? topic "move")
           (net-entity-set-fast! srv (player-eid cid) "pos" payload)]
          [(equal? topic "attack")
           (let* ([target-eid (player-eid payload)]
                  [hp (net-entity-get-or srv target-eid "hp" 0)]
                  [new-hp (if (> hp 50) (- hp 50) 0)])
             (net-entity-set! srv target-eid "hp" new-hp)
             (when (= new-hp 0)
               (let ([kills (+ (net-entity-get-or srv (player-eid cid) "kills" 0) 1)])
                 (net-entity-set! srv (player-eid cid) "kills" kills)
                 (net-broadcast! srv 'reliable "kill-feed" (list cid payload))
                 ;; Respawn target at full HP
                 (net-entity-set! srv target-eid "hp" 100))))])))
    (net-recv srv)))

(define (update dt)
  (set! tick (+ tick 1))
  (net-poll-all! dt)
  (server-tick)

  ;; Check when all 3 clients are connected
  (when (and (not all-joined)
             (= (length (net-clients srv)) 3)
             (net-connected? "arena-p1")
             (net-connected? "arena-p2")
             (net-connected? "arena-p3"))
    (set! all-joined #t)
    (displayln (string-append "[arena] all 3 players joined at tick " (number->string tick))))

  ;; Simulate movement & attacks once everyone is connected
  (when all-joined
    (net-client-send! "arena-p1" 'unreliable "move" (vector (* tick 0.5) 0.0 1.0))
    (net-client-send! "arena-p2" 'unreliable "move" (vector (* tick -0.5) 0.0 2.0))
    (when (or (= tick 25) (= tick 35))
      ;; Player 1 attacks Player 2 twice (50 dmg each -> kill & respawn)
      (net-client-send! "arena-p1" 'reliable "attack" 2)))

  ;; Clients consume kill-feed broadcasts
  (for-each
    (lambda (c)
      (for-each
        (lambda (msg)
          (when (equal? (net-msg-topic msg) "kill-feed")
            (set! kill-announcements (+ kill-announcements 1))))
        (net-recv c)))
    clients)

  ;; Finish simulation at tick 60 and assert final authoritative state
  (if (>= tick 60)
      (begin
        (assert-true all-joined "all 3 players should have joined")
        (assert-true (>= kill-announcements 3) "all 3 clients should receive kill-feed broadcast")
        (assert-true (= (net-entity-get "arena-p3" "p-1" "kills") 1)
                     "p3 should see p-1 has 1 kill via entity replication")
        (assert-true (= (net-entity-get "arena-p2" "p-2" "hp") 100)
                     "p2 should have respawned with hp=100")
        (displayln (string-append "[arena] finished! entities="
                                  (to-string (net-entities "arena-p1"))
                                  " p1-stats="
                                  (to-string (net-stats "arena-p1"))))
        (displayln "[07_multiplayer_arena_sim] PASS")
        'stop)
      #t))
