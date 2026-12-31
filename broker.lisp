(in-package #:cl-slurm-rest)

(define-condition broker-filtered-response (warning) ()
  (:report (lambda (condition stream)
             (declare (ignore condition))
             (write-string "The broker filtered this response; the result is partial." stream))))

(defmethod broker-locked-p ((cause clustergeist-broker:broker-error))
  (equal (clustergeist-broker:broker-error-code cause) "locked"))

(defun make-broker-transport (profile &key (socket-path "/run/clustergeist-broker/broker.sock")
                                           verify-peer (send #'clustergeist-broker:request))
  "Return a buffered broker transport for PROFILE. SEND and VERIFY-PEER must be trusted."
  (check-type profile string)
  (lambda (method url headers content connect-timeout read-timeout mode)
    (declare (ignore connect-timeout read-timeout))
    ;; Slurm constructs absolute URLs. The broker accepts only their encoded target.
    (let* ((authority-start (+ 3 (or (search "://" url) (error "Invalid request URL."))))
           (target-start (or (position #\/ url :start authority-start) (error "Missing request target.")))
           (target (subseq url target-start)))
      (multiple-value-bind (status response-headers bytes filtered-p)
          (funcall send socket-path profile (string-upcase (symbol-name method)) target
                   :headers headers
                   :body (when content (babel:string-to-octets content :encoding :utf-8))
                   :verify-peer verify-peer)
        (when filtered-p (warn 'broker-filtered-response))
        (values (cond ((and (eq mode :stream) (<= 200 status 299))
                       (flexi-streams:make-in-memory-input-stream bytes))
                      ((<= 200 status 299)
                       (babel:octets-to-string bytes :encoding :utf-8))
                      (t
                       ;; Preserve an HTTP error and its original body even when it is not UTF-8.
                       (handler-case (babel:octets-to-string bytes :encoding :utf-8)
                         (babel-encodings:character-decoding-error () bytes))))
                status response-headers)))))
