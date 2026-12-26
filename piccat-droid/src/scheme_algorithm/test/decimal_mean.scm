(import (scheme base) (stak rust))

(define closes
  (let loop ((index (- (bar-count) 1)) (values '()))
    (if (negative? index)
      values
      (loop (- index 1) (cons (bar-close-decimal index) values)))))

(define mean (decimal-mean closes))
(log! (decimal->string mean))
(when (pair? closes)
  (log! (if (decimal>? mean (car closes)) "greater" "not greater")))
