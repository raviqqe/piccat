(import (scheme base) (stak rust))

(define index (- (bar-count) 1))

(define (log-number number)
  (log! (number->string number)))

(log-number (bar-count))
(log-number (bar-opened-at index))
(log-number (bar-open index))
(log-number (bar-high index))
(log-number (bar-low index))
(log-number (bar-close index))
(log-number (bar-volume index))
(log-number (bar-trade-count index))
(log-number (bar-interval))
(log-number (position-quantity))
(log-number (position-average-cost))
(log-number (cash))
