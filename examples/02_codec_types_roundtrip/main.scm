;; Example 02: Binary codec roundtrip for all supported Scheme value types
;; Covers: bool, negative/zero/positive ints, floats, UTF-8 strings, symbols,
;;         lists, vectors, nested hash maps, and bytevectors over the wire.

(define (assert-eq actual expected label)
  (when (not (equal? actual expected))
    (error! (string-append "ASSERT FAILED (" label "): expected "
                           (to-string expected) ", got " (to-string actual)))))

(define (pump ticks)
  (let loop ([i 0])
    (when (< i ticks)
      (net-poll-all! 0.016)
      (net-sleep-ms 5)
      (loop (+ i 1)))))

(define srv (net-server-start! "codec-srv" "127.0.0.1:0" 4))
(define cli (net-client-connect! "codec-cli" (net-local-addr srv) 1))

(let loop ([i 0])
  (when (and (< i 200) (not (net-connected? cli)))
    (net-poll-all! 0.016)
    (net-sleep-ms 5)
    (loop (+ i 1))))

(define sample-payload
  (hash 'flag-t #t
        'flag-f #f
        'zero 0
        'neg-int -987654321
        'pos-int 123456789
        'float-val -3.14159265
        'utf8 "你好 scheme_net! 🚀"
        'sym 'player-state
        'nested-list (list 1 "two" 'three (list #t #f))
        'pos-vec (vector 10.5 -20.25 30.0)
        'raw-bytes (bytes 0 1 127 128 255)))

(net-client-send! cli 'reliable "codec-test" sample-payload)
(pump 10)

(define msgs (net-recv srv))
(assert-eq (length msgs) 1 "server received 1 message")
(define received (net-msg-payload (car msgs)))

(assert-eq (hash-get received 'flag-t) #t "flag-t")
(assert-eq (hash-get received 'flag-f) #f "flag-f")
(assert-eq (hash-get received 'zero) 0 "zero")
(assert-eq (hash-get received 'neg-int) -987654321 "neg-int")
(assert-eq (hash-get received 'pos-int) 123456789 "pos-int")
(assert-eq (hash-get received 'float-val) -3.14159265 "float-val")
(assert-eq (hash-get received 'utf8) "你好 scheme_net! 🚀" "utf8")
(assert-eq (hash-get received 'sym) 'player-state "sym")
(assert-eq (hash-get received 'nested-list) (list 1 "two" 'three (list #t #f)) "nested-list")
(assert-eq (hash-get received 'raw-bytes) (bytes 0 1 127 128 255) "raw-bytes")

(define pos (hash-get received 'pos-vec))
(assert-eq (vector-ref pos 0) 10.5 "pos[0]")
(assert-eq (vector-ref pos 1) -20.25 "pos[1]")
(assert-eq (vector-ref pos 2) 30.0 "pos[2]")

(net-close-all!)
(displayln "[02_codec_types_roundtrip] PASS")
