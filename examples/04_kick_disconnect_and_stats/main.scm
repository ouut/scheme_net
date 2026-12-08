;; Example 04: Server kick/disconnect, disconnect reasons, slot management & network stats
;; Covers: net-disconnect!, net-event-reason, net-stats, net-has-slot?, net-close!, net-clients

(define (assert-true cond msg)
  (when (not cond)
    (error! (string-append "ASSERT FAILED: " msg))))

(define (list-any pred xs)
  (cond
    [(null? xs) #f]
    [(pred (car xs)) #t]
    [else (list-any pred (cdr xs))]))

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

(define srv (net-server-start! "kick-srv" "127.0.0.1:0" 8))
(define addr (net-local-addr srv))
(define c1 (net-client-connect! "kick-c1" addr 10))
(define c2 (net-client-connect! "kick-c2" addr 20))

(wait-connected c1)
(wait-connected c2)
(pump 10)

;; Drain initial connect events
(net-events srv)
(net-events c1)
(net-events c2)

;; Check net-stats on both server and client
(define s-stats (net-stats srv))
(define c-stats (net-stats c1))
(assert-true (equal? (hash-get s-stats 'is-server) #t) "server stats is-server=#t")
(assert-true (equal? (hash-get s-stats 'client-count) 2) "server stats client-count=2")
(assert-true (equal? (hash-get c-stats 'is-server) #f) "client stats is-server=#f")
(assert-true (equal? (hash-get c-stats 'connected) #t) "client stats connected=#t")
(assert-true (>= (hash-get c-stats 'rtt-ms) 0.0) "client stats rtt-ms >= 0")

;; Server kicks client 10
(net-disconnect! srv 10)
(pump 20)

(define srv-evs (net-events srv))
(define c1-evs (net-events c1))
(assert-true (list-any (lambda (e) (and (equal? (net-event-kind e) 'disconnected)
                                   (= (net-event-client-id e) 10)
                                   (> (string-length (net-event-reason e)) 0)))
                  srv-evs)
             "server should emit disconnected event with reason for client 10")
(assert-true (list-any (lambda (e) (and (equal? (net-event-kind e) 'disconnected)
                                   (> (string-length (net-event-reason e)) 0)))
                  c1-evs)
             "kicked client should emit disconnected event with reason")
(assert-true (not (net-connected? c1)) "c1 should be disconnected")
(assert-true (= (length (net-clients srv)) 1) "only client 20 remains")

;; Test net-has-slot? and single-slot net-close!
(assert-true (net-has-slot? c1) "c1 slot exists before close")
(assert-true (net-close! c1) "net-close! returns #t for existing slot")
(assert-true (not (net-has-slot? c1)) "c1 slot removed after close")
(assert-true (not (net-close! c1)) "second net-close! returns #f")
(assert-true (net-connected? c2) "c2 stays connected after closing c1")

(net-close-all!)
(assert-true (not (net-has-slot? srv)) "close-all removes server slot")
(displayln "[04_kick_disconnect_and_stats] PASS")
