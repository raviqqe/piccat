; A moving average crossover algorithm.
;
; It holds a fixed quantity of a security while a fast simple moving average of close prices is
; above a slow one, and holds nothing otherwise. It ignores bars without trades.

(import (scheme base) (stak rust))

(define fast-period 10)
(define slow-period 30)
(define quantity 1)

(define (traded-closes)
  (let loop ((index (- (bar-count) 1)) (remaining slow-period) (closes '()))
    (cond
      ((or (zero? remaining) (negative? index))
        closes)
      ((zero? (bar-trade-count index))
        (loop (- index 1) remaining closes))
      (else
        (loop (- index 1) (- remaining 1) (cons (bar-close-decimal index) closes))))))

(let ((closes (traded-closes)))
  (when (= (length closes) slow-period)
    (let ((fast (decimal-mean (list-tail closes (- slow-period fast-period))))
          (slow (decimal-mean closes)))
      (log!
        (string-append
          "fast moving average: "
          (decimal->string fast)
          ", slow moving average: "
          (decimal->string slow)))
      (if (decimal>? fast slow)
        (set-target-position! quantity "fast moving average above slow one")
        (set-target-position! 0 "fast moving average not above slow one")))))
