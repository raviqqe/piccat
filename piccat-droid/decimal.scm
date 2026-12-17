(import (scheme base) (stak rust))

(define (bar-close-decimal index)
  (unless (integer? index)
    (error "invalid bar index"))
  (droid-bar-close-decimal index))

(define (decimal-mean values)
  (unless (and (pair? values) (list? values))
    (error "expected a nonempty list of decimals"))
  (let loop ((rest values) (sum (droid-decimal-sum)))
    (if (null? rest)
      (droid-decimal-mean sum)
      (loop (cdr rest) (droid-decimal-add sum (car rest))))))
