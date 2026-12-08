;; Standalone headless authoritative game server example.
;; Run with: cargo run -- examples/headless_server --tick-hz 30

(define srv #f)
(define elapsed 0.0)

(define (init)
  (set! srv (net-server-start! "server" "127.0.0.1:5000" 64))
  (net-entity-set! srv "world" "motd" "Welcome to scheme_net!")
  (displayln (string-append "[server] listening on " (net-local-addr srv))))

(define (update dt)
  (set! elapsed (+ elapsed dt))
  (net-poll! srv dt)

  ;; Handle join/leave
  (for-each
    (lambda (ev)
      (let ([kind (net-event-kind ev)]
            [cid (net-event-client-id ev)])
        (cond
          [(equal? kind 'connected)
           (let ([eid (string-append "player-" (number->string cid))])
             (displayln (string-append "[server] player joined: " eid))
             (net-entity-set! srv eid "hp" 100)
             (net-entity-set-fast! srv eid "pos" (vector 0.0 0.0 0.0)))]
          [(equal? kind 'disconnected)
           (let ([eid (string-append "player-" (number->string cid))])
             (displayln (string-append "[server] player left: " eid))
             (net-entity-remove! srv eid))])))
    (net-events srv))

  ;; Handle client messages
  (for-each
    (lambda (msg)
      (let ([cid (net-msg-sender msg)]
            [topic (net-msg-topic msg)]
            [payload (net-msg-payload msg)])
        (cond
          [(equal? topic "move")
           (let ([eid (string-append "player-" (number->string cid))])
             (net-entity-set-fast! srv eid "pos" payload))]
          [(equal? topic "chat")
           (net-broadcast! srv 'reliable "chat" (list cid payload))])))
    (net-recv srv))
  #t)
