;; Example 06: Request-Response (RPC / RemoteFunction) pattern over reliable topic messages
;; Demonstrates building typed request/response calls with correlation IDs on top of scheme_net.

(define (assert-true cond msg)
  (when (not cond)
    (error! (string-append "ASSERT FAILED: " msg))))

(define (pump ticks)
  (let loop ([i 0])
    (when (< i ticks)
      (net-poll-all! 0.016)
      (net-sleep-ms 5)
      (loop (+ i 1)))))

(define srv (net-server-start! "rpc-srv" "127.0.0.1:0" 8))
(define cli (net-client-connect! "rpc-cli" (net-local-addr srv) 42))

(let loop ([i 0])
  (when (and (< i 200) (not (net-connected? cli)))
    (net-poll-all! 0.016)
    (net-sleep-ms 5)
    (loop (+ i 1))))

;; Server-side inventory database
(define shop-prices (hash "sword" 150 "potion" 25 "shield" 90))
(define player-gold 200)

(define (server-step)
  (for-each
    (lambda (msg)
      (when (equal? (net-msg-topic msg) "rpc-req")
        (let* ([cid (net-msg-sender msg)]
               [req (net-msg-payload msg)]
               [req-id (hash-get req 'id)]
               [method (hash-get req 'method)]
               [item (hash-get req 'item)])
          (cond
            [(equal? method 'buy)
             (let ([price (hash-get shop-prices item)])
               (if (>= player-gold price)
                   (begin
                     (set! player-gold (- player-gold price))
                     (net-send! srv cid 'reliable "rpc-res"
                                (hash 'id req-id 'ok #t 'gold player-gold 'item item)))
                   (net-send! srv cid 'reliable "rpc-res"
                              (hash 'id req-id 'ok #f 'error "insufficient-gold" 'gold player-gold))))]))))
    (net-recv srv)))

(define (rpc-call req-id method item)
  (net-client-send! cli 'reliable "rpc-req"
                    (hash 'id req-id 'method method 'item item))
  (let loop ([i 0])
    (when (>= i 100)
      (error! "RPC timeout"))
    (net-poll-all! 0.016)
    (server-step)
    (let ([reply (let find ([msgs (net-recv cli)])
                   (cond
                     [(null? msgs) #f]
                     [(and (equal? (net-msg-topic (car msgs)) "rpc-res")
                           (= (hash-get (net-msg-payload (car msgs)) 'id) req-id))
                      (net-msg-payload (car msgs))]
                     [else (find (cdr msgs))]))])
      (if reply
          reply
          (begin
            (net-sleep-ms 5)
            (loop (+ i 1)))))))

;; First purchase succeeds: 200 - 150 = 50 gold left
(define res1 (rpc-call 1 'buy "sword"))
(assert-true (equal? (hash-get res1 'ok) #t) "buying sword should succeed")
(assert-true (= (hash-get res1 'gold) 50) "remaining gold should be 50")

;; Second purchase fails: shield costs 90 > 50
(define res2 (rpc-call 2 'buy "shield"))
(assert-true (equal? (hash-get res2 'ok) #f) "buying shield should fail")
(assert-true (equal? (hash-get res2 'error) "insufficient-gold") "error reason should match")

(net-close-all!)
(displayln "[06_rpc_request_response] PASS")
