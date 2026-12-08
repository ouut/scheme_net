;; Sub-module demonstrating (require-builtin net) + (require "scheme-net/prelude")
;; and compact (net-vec3 ...) / (net-color ...) values in a headless server.

(require-builtin net)
(require "scheme-net/prelude")

(provide world-spawn-player!
         world-handle-message!)

(define (world-spawn-player! srv cid)
  (let ([eid (string-append "player-" (number->string cid))])
    (net-entity-set! srv eid "hp" 100)
    (net-entity-set! srv eid "color" (net-color 0.2 0.8 1.0 1.0))
    (net-entity-set-fast! srv eid "pos" (net-vec3 (* cid 2.0) 0.0 0.0))
    eid))

(define (world-handle-message! srv msg)
  (let ([cid (net-msg-sender msg)]
        [topic (net-msg-topic msg)]
        [payload (net-msg-payload msg)])
    (when (equal? topic "move")
      (let ([eid (string-append "player-" (number->string cid))])
        (net-entity-set-fast! srv eid "pos" payload)))))
