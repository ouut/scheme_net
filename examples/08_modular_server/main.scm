;; Example 08: Multi-file modular headless server with state persistence & hot-reload hooks
;; Run with:
;;   cargo run -- examples/08_modular_server --tick-hz 30 --watch
;; Or test cleanly in CI with:
;;   cargo run -- examples/08_modular_server --tick-hz 60 --max-ticks 20

(require "world.scm")

(define srv #f)

(define (init)
  (set! srv (net-server-start! "mod-srv" "127.0.0.1:0" 32))
  (state-set! 'wave (state-get 'wave 1))
  (state-set! 'ticks 0)
  (displayln (string-append "[modular-server] started on " (net-local-addr srv)
                            " wave=" (number->string (state-get 'wave 1)))))

(define (on-reload)
  ;; Re-attach to the existing NetContext slot without dropping connections
  (set! srv (net-server-start! "mod-srv" "127.0.0.1:0" 32))
  (displayln (string-append "[modular-server] hot-reloaded! preserved ticks="
                            (number->string (state-get 'ticks 0)))))

(define (update dt)
  (net-poll! srv dt)
  (state-set! 'ticks (+ (state-get 'ticks 0) 1))

  (for-each
    (lambda (ev)
      (when (equal? (net-event-kind ev) 'connected)
        (world-spawn-player! srv (net-event-client-id ev))))
    (net-events srv))

  (for-each
    (lambda (msg) (world-handle-message! srv msg))
    (net-recv srv))
  #t)

(define (on-shutdown)
  (displayln (string-append "[modular-server] graceful shutdown after "
                            (number->string (state-get 'ticks 0)) " ticks")))
