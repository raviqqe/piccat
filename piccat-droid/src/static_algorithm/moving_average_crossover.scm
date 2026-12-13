; A moving average crossover algorithm.
;
; It holds a fixed quantity of a security while a fast simple moving average of close prices is
; above a slow one, and holds nothing otherwise. It ignores bars without trades.

(import (scheme base) (stak rust))

(define fast-period 10)
(define slow-period 30)
(define quantity 1)
(define epsilon (expt 2 -52))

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
  (let* ((window (list-tail closes (- (length closes) period)))
         (base (car window)))
    (+ base (/ (apply + (map (lambda (close) (- close base)) window)) period))))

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
      ; Equal averages can differ by a rounding error in double precision.
      (if (> (- fast slow) (* epsilon (max (abs fast) (abs slow))))
        (set-target-position! quantity "fast moving average above slow one")
        (set-target-position! 0 "fast moving average not above slow one")))))
