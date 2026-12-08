;; Example 01: Multi-channel topic messaging & routing
;; Covers: net-server-start!, net-client-connect!, net-local-addr, net-poll!,
;;         net-connected?, net-clients, net-events, net-event-kind, net-event-client-id,
;;         net-client-send!, net-send!, net-broadcast!, net-broadcast-except!,
;;         net-recv, net-msg-sender, net-msg-channel, net-msg-topic, net-msg-payload,
;;         net-sleep-ms, net-close-all!

(define (assert-true cond msg)
  (when (not cond)
    (error! (string-append "ASSERT FAILED: " msg))))

(define (poll-all-individually slots ticks)
  (let loop ([i 0])
    (when (< i ticks)
      (for-each (lambda (s) (net-poll! s 0.016)) slots)
      (net-sleep-ms 5)
      (loop (+ i 1)))))

(define (wait-connected slots cli max-ticks)
  (let loop ([i 0])
    (cond
      [(net-connected? cli) #t]
      [(>= i max-ticks) (error! (string-append "TIMEOUT connecting " cli))]
      [else
       (for-each (lambda (s) (net-poll! s 0.016)) slots)
       (net-sleep-ms 5)
       (loop (+ i 1))])))

(define srv (net-server-start! "ch-srv" "127.0.0.1:0" 8))
(define addr (net-local-addr srv))
(define c1 (net-client-connect! "ch-c1" addr 1))
(define c2 (net-client-connect! "ch-c2" addr 2))
(define c3 (net-client-connect! "ch-c3" addr 3))
(define all-slots (list srv c1 c2 c3))

(wait-connected all-slots c1 200)
(wait-connected all-slots c2 200)
(wait-connected all-slots c3 200)
(poll-all-individually all-slots 8)

;; Verify server saw 3 connected clients
(define joined-ids
  (map net-event-client-id
       (filter (lambda (ev) (equal? (net-event-kind ev) 'connected))
               (net-events srv))))
(assert-true (= (length (net-clients srv)) 3) "server should have 3 clients")
(assert-true (= (length joined-ids) 3) "server should receive 3 connected events")

;; 1) Client 1 sends on all three channels
(net-client-send! c1 'reliable "chat" "hello-ordered")
(net-client-send! c1 'reliable-unordered "notify" "hello-unordered")
(net-client-send! c1 'unreliable "move" (vector 1.0 2.0 3.0))
(poll-all-individually all-slots 10)

(define srv-msgs (net-recv srv))
(define has-reliable #f)
(define has-unordered #f)
(for-each
  (lambda (m)
    (when (and (= (net-msg-sender m) 1)
               (equal? (net-msg-channel m) 'reliable)
               (equal? (net-msg-topic m) "chat")
               (equal? (net-msg-payload m) "hello-ordered"))
      (set! has-reliable #t))
    (when (and (= (net-msg-sender m) 1)
               (equal? (net-msg-channel m) 'reliable-unordered)
               (equal? (net-msg-topic m) "notify")
               (equal? (net-msg-payload m) "hello-unordered"))
      (set! has-unordered #t)))
  srv-msgs)
(assert-true has-reliable "server should receive reliable message")
(assert-true has-unordered "server should receive reliable-unordered message")

;; 2) Direct unicast: server -> client 2 only
(net-send! srv 2 'reliable "whisper" "secret-for-c2")
;; 3) Broadcast to all: server -> c1, c2, c3
(net-broadcast! srv 'reliable "announce" "server-wide")
;; 4) Broadcast except client 1: server -> c2, c3 only
(net-broadcast-except! srv 1 'reliable "others" "not-for-c1")
(poll-all-individually all-slots 10)

(define (has-topic? msgs topic payload)
  (let loop ([xs msgs])
    (cond
      [(null? xs) #f]
      [(and (equal? (net-msg-topic (car xs)) topic)
            (equal? (net-msg-payload (car xs)) payload))
       #t]
      [else (loop (cdr xs))])))

(define m1 (net-recv c1))
(define m2 (net-recv c2))
(define m3 (net-recv c3))

;; c1 gets announce, but NOT whisper or others
(assert-true (has-topic? m1 "announce" "server-wide") "c1 should get announce")
(assert-true (not (has-topic? m1 "whisper" "secret-for-c2")) "c1 must not get whisper")
(assert-true (not (has-topic? m1 "others" "not-for-c1")) "c1 must not get broadcast-except")

;; c2 gets all three
(assert-true (has-topic? m2 "whisper" "secret-for-c2") "c2 should get whisper")
(assert-true (has-topic? m2 "announce" "server-wide") "c2 should get announce")
(assert-true (has-topic? m2 "others" "not-for-c1") "c2 should get broadcast-except")

;; c3 gets announce and others, not whisper
(assert-true (not (has-topic? m3 "whisper" "secret-for-c2")) "c3 must not get whisper")
(assert-true (has-topic? m3 "announce" "server-wide") "c3 should get announce")
(assert-true (has-topic? m3 "others" "not-for-c1") "c3 should get broadcast-except")

(net-close-all!)
(displayln "[01_channels_and_broadcast] PASS")
