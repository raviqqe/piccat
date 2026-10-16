; A moving average crossover algorithm.
;
; It holds a fixed quantity of a security while a fast simple moving average of close prices is
; above a slow one, and holds nothing otherwise.

(import (scheme base) (stak rust))

(define fast-period 10)
(define slow-period 30)
(define quantity 1)

(define (moving-average period)
  (let loop ((index (- (bar-count) period)) (sum 0))
    (if (= index (bar-count))
      (/ sum period)
      (loop (+ index 1) (+ sum (bar-close index))))))

(when (>= (bar-count) slow-period)
  (let ((fast (moving-average fast-period))
        (slow (moving-average slow-period)))
    (log!
      (string-append
        "fast moving average: "
        (number->string fast)
        ", slow moving average: "
        (number->string slow)))
    (if (> fast slow)
      (set-target-position! quantity "fast moving average above slow one")
      (set-target-position! 0 "fast moving average not above slow one"))))
