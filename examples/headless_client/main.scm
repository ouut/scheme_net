;; Standalone headless client example.
;; Run after starting headless_server:
;;   cargo run -- examples/headless_client --tick-hz 30 --max-ticks 90

(define cli #f)
(define tick-count 0)

(define (init)
  (set! cli (net-client-connect! "client" "127.0.0.1:5000" 1))
  (displayln "[client] connecting to 127.0.0.1:5000..."))

(define (update dt)
  (set! tick-count (+ tick-count 1))
  (net-poll! cli dt)

  (for-each
    (lambda (ev)
      (when (equal? (net-event-kind ev) 'connected)
        (displayln "[client] connected!")
        (net-client-send! cli 'reliable "chat" "hi from headless client")))
    (net-events cli))

  (when (and (net-connected? cli) (= (modulo tick-count 15) 0))
    (let ([x (* tick-count 0.1)])
      (net-client-send! cli 'unreliable "move" (vector x 0.0 0.0))
      (displayln (string-append "[client] entities=" (to-string (net-entities cli))))))

  (for-each
    (lambda (msg)
      (displayln (string-append "[client] msg topic=" (net-msg-topic msg)
                                " payload=" (to-string (net-msg-payload msg)))))
    (net-recv cli))
  #t)
