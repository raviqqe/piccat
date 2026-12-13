; A moving average crossover algorithm.
;
; It holds a fixed quantity of a security while a fast simple moving average of close prices is
; above a slow one, and holds nothing otherwise. It ignores bars without trades.

(import (scheme base) (stak rust))

(define fast-period 10)
(define slow-period 30)
(define quantity 1)

(define (traded-closes)
  (let loop ((index (- (bar-count) 1)) (closes '()))
    (cond
      ((negative? index)
        closes)
      ((zero? (bar-trade-count index))
        (loop (- index 1) closes))
      (else
        (loop (- index 1) (cons (bar-close index) closes))))))

(define (moving-average closes period)
  (/ (apply + (list-tail closes (- (length closes) period))) period))

(let ((closes (traded-closes)))
  (when (>= (length closes) slow-period)
    (let ((fast (moving-average closes fast-period))
          (slow (moving-average closes slow-period)))
      (log!
        (string-append
          "fast moving average: "
          (number->string fast)
          ", slow moving average: "
          (number->string slow)))
      (if (> fast slow)
        (set-target-position! quantity "fast moving average above slow one")
        (set-target-position! 0 "fast moving average not above slow one")))))
