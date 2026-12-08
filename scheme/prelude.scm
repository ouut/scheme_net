;; scheme_net prelude - standard Steel module exporting ergonomic helpers
;; on top of the built-in "net" module.

(require-builtin net)

(provide net-event-kind
         net-event-client-id
         net-event-reason
         net-msg-sender
         net-msg-channel
         net-msg-topic
         net-msg-payload
         net-sync-event-kind
         net-sync-event-entity
         net-sync-event-key
         net-entity-get-or)

;; Event field accessors:
;;   '(connected client-id)
;;   '(disconnected client-id reason)
(define (net-event-kind ev) (car ev))
(define (net-event-client-id ev) (cadr ev))
(define (net-event-reason ev) (if (> (length ev) 2) (caddr ev) ""))

;; Message field accessors:
;;   '(sender-id channel topic payload)
(define (net-msg-sender msg) (car msg))
(define (net-msg-channel msg) (cadr msg))
(define (net-msg-topic msg) (caddr msg))
(define (net-msg-payload msg) (cadddr msg))

;; Sync event field accessors:
;;   '(snapshot)
;;   '(spawned eid)
;;   '(updated eid key)
;;   '(attr-removed eid key)
;;   '(removed eid)
(define (net-sync-event-kind ev) (car ev))
(define (net-sync-event-entity ev) (if (> (length ev) 1) (cadr ev) #f))
(define (net-sync-event-key ev) (if (> (length ev) 2) (caddr ev) #f))

;; Convenience: get entity attribute with a fallback default value.
(define (net-entity-get-or slot eid key default)
  (let ([v (net-entity-get slot eid key)])
    (if (equal? v #f) default v)))
