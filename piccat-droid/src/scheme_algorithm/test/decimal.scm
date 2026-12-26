(import (scheme base) (stak rust))

(define left (bar-close-decimal 0))
(define right (bar-close-decimal 1))

(set-target-position! 1 "before arithmetic")
(log! (decimal->string left))
(log! (decimal->string (decimal+ left right)))
(log! (decimal->string (decimal- left right)))
(log! (decimal->string (decimal* left right)))
(log! (decimal->string (decimal/ left right)))
(log! (if (decimal>? left right) "greater" "not greater"))
