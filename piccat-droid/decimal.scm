(import (scheme base) (stak rust))

(define (bar-close-decimal index)
  (unless (integer? index)
    (error "invalid bar index"))
  (droid-bar-close-decimal index))
