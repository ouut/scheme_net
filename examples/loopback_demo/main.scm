;; Single-process headless loopback demo:
;; Verifies connection lifecycle, 3-channel topic messaging, entity dirty sync,
;; late-joiner full snapshot, and entity removal — without any graphics window.

(define (assert-true cond msg)
  (when (not cond)
    (error! (string-append "ASSERT FAILED: " msg))))

(define (pump-ticks ticks)
  (let loop ([i 0])
    (when (< i ticks)
      (net-poll-all! 0.016)
      (net-sleep-ms 5)
      (loop (+ i 1)))))

(define (wait-until pred max-ticks label)
  (let loop ([i 0])
    (cond
      [(pred) #t]
      [(>= i max-ticks)
       (error! (string-append "TIMEOUT waiting for: " label))]
      [else
       (net-poll-all! 0.016)
       (net-sleep-ms 5)
       (loop (+ i 1))])))

(displayln "[demo] starting loopback server...")
(define srv (net-server-start! "srv" "127.0.0.1:0" 16))
(define addr (net-local-addr srv))
(displayln (string-append "[demo] server listening on " addr))

;; Pre-populate an entity before any client joins (tests late-joiner full snapshot)
(net-entity-set! srv "boss-1" "name" "Dragon")
(net-entity-set! srv "boss-1" "hp" 500)
(net-entity-set-fast! srv "boss-1" "pos" (vector 10.0 0.0 -5.0))

;; Connect client 1
(define c1 (net-client-connect! "c1" addr 101))
(wait-until (lambda () (net-connected? c1)) 200 "client 1 connect")
(pump-ticks 10)

;; Client 1 should have received the full snapshot with boss-1
(assert-true (net-entity-has? c1 "boss-1") "c1 should see boss-1 from snapshot")
(assert-true (equal? (net-entity-get c1 "boss-1" "hp") 500) "c1 boss-1 hp should be 500")
(displayln "[demo] client 1 connected and received initial snapshot!")

;; Test 3-channel topic messaging: client -> server -> broadcast
(net-client-send! c1 'reliable 'chat "hello server!")
(net-client-send! c1 'unreliable 'input (hash 'dx 1 'dy 0 'jump #t))
(pump-ticks 10)

(define srv-msgs (net-recv srv))
(assert-true (>= (length srv-msgs) 1) "server should receive messages from c1")
(displayln (string-append "[demo] server received " (number->string (length srv-msgs)) " message(s)"))

;; Server mutates entity (dirty delta)
(net-entity-set! srv "boss-1" "hp" 420)
(net-entity-set-fast! srv "boss-1" "pos" (vector 12.5 1.0 -4.0))
(pump-ticks 10)
(assert-true (equal? (net-entity-get c1 "boss-1" "hp") 420) "c1 should see updated hp=420")

;; Late-joining client 2 should automatically receive the latest full snapshot (hp=420)
(define c2 (net-client-connect! "c2" addr 102))
(wait-until (lambda () (net-connected? c2)) 200 "client 2 connect")
(pump-ticks 10)
(assert-true (equal? (net-entity-get c2 "boss-1" "hp") 420) "late-joiner c2 should see hp=420")
(displayln "[demo] late-joiner client 2 received up-to-date snapshot!")

;; Remove entity on server and verify both clients remove it
(net-entity-remove! srv "boss-1")
(pump-ticks 10)
(assert-true (not (net-entity-has? c1 "boss-1")) "c1 should remove boss-1")
(assert-true (not (net-entity-has? c2 "boss-1")) "c2 should remove boss-1")

(net-close-all!)
(displayln "[demo] ALL LOOPBACK CHECKS PASSED!")
