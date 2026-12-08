;; Example 03: Complete entity attribute replication lifecycle
;; Covers: net-entity-set!, net-entity-set-fast!, net-entity-remove-attr!,
;;         net-entity-remove!, net-entity-get, net-entity-get-or, net-entity-has?,
;;         net-entities, net-entity-attrs, net-sync-events,
;;         net-sync-event-kind, net-sync-event-entity, net-sync-event-key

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

(define srv (net-server-start! "sync-srv" "127.0.0.1:0" 8))
(define addr (net-local-addr srv))

;; Pre-create entities before clients connect
(net-entity-set! srv "e1" "kind" "npc")
(net-entity-set! srv "e1" "hp" 100)
(net-entity-set! srv "e1" "alive" #f)
(net-entity-set! srv "e1" "buff" "shield")
(net-entity-set-fast! srv "e1" "pos" (vector 1.0 2.0 3.0))

;; Verify server-side inspection APIs (including stored #f vs missing key)
(assert-true (net-entity-has? srv "e1") "server has e1")
(assert-true (equal? (net-entities srv) (list "e1")) "server entity list")
(assert-true (equal? (net-entity-get-or srv "e1" "alive" #t) #f) "get-or preserves stored #f")
(assert-true (equal? (net-entity-get-or srv "e1" "missing-key" 'fallback) 'fallback) "get-or fallback")

;; Client 1 joins and receives full snapshot
(define c1 (net-client-connect! "sync-c1" addr 1))
(wait-connected c1)
(pump 10)

(define evs1 (net-sync-events c1))
(assert-true (list-any (lambda (e) (equal? (net-sync-event-kind e) 'snapshot)) evs1)
             "c1 should receive snapshot sync event")
(assert-true (list-any (lambda (e) (and (equal? (net-sync-event-kind e) 'spawned)
                                   (equal? (net-sync-event-entity e) "e1"))) evs1)
             "c1 should receive spawned event for e1")

;; Inspect entity attrs map on client 1
(define attrs1 (net-entity-attrs c1 "e1"))
(assert-true (equal? (hash-get attrs1 "kind") "npc") "attrs kind=npc")
(assert-true (equal? (hash-get attrs1 "hp") 100) "attrs hp=100")

;; Mutate attributes (dirty delta: reliable + unreliable fast)
(net-entity-set! srv "e1" "hp" 60)
(net-entity-set-fast! srv "e1" "pos" (vector 5.0 6.0 7.0))
(pump 10)

(define evs2 (net-sync-events c1))
(assert-true (list-any (lambda (e) (and (equal? (net-sync-event-kind e) 'updated)
                                   (equal? (net-sync-event-entity e) "e1")
                                   (equal? (net-sync-event-key e) "hp"))) evs2)
             "c1 should receive updated event for hp")
(assert-true (equal? (net-entity-get c1 "e1" "hp") 60) "c1 hp updated to 60")

;; Remove single attribute
(assert-true (net-entity-remove-attr! srv "e1" "buff") "remove-attr returns #t")
(assert-true (not (net-entity-remove-attr! srv "e1" "buff")) "second remove-attr returns #f")
(pump 10)

(define evs3 (net-sync-events c1))
(assert-true (list-any (lambda (e) (and (equal? (net-sync-event-kind e) 'attr-removed)
                                   (equal? (net-sync-event-entity e) "e1")
                                   (equal? (net-sync-event-key e) "buff"))) evs3)
             "c1 should receive attr-removed event")
(assert-true (equal? (net-entity-get c1 "e1" "buff") #f) "buff should be gone on c1")
(assert-true (equal? (net-entity-get-or c1 "e1" "buff" "none") "none") "get-or returns default")

;; Late-joiner client 2 gets snapshot reflecting hp=60 and no buff
(define c2 (net-client-connect! "sync-c2" addr 2))
(wait-connected c2)
(pump 10)
(assert-true (equal? (net-entity-get c2 "e1" "hp") 60) "c2 snapshot has hp=60")
(assert-true (equal? (net-entity-get c2 "e1" "buff") #f) "c2 snapshot has no buff")

;; Remove entire entity
(assert-true (net-entity-remove! srv "e1") "remove entity returns #t")
(pump 10)

(define evs4 (net-sync-events c1))
(assert-true (list-any (lambda (e) (and (equal? (net-sync-event-kind e) 'removed)
                                   (equal? (net-sync-event-entity e) "e1"))) evs4)
             "c1 should receive removed event")
(assert-true (not (net-entity-has? c1 "e1")) "c1 no longer has e1")
(assert-true (not (net-entity-has? c2 "e1")) "c2 no longer has e1")
(assert-true (equal? (net-entity-attrs c1 "e1") #f) "removed entity attrs is #f")

(net-close-all!)
(displayln "[03_entity_sync_full_lifecycle] PASS")
