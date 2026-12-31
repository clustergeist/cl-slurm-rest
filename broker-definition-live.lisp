;;; Run from the project root with a sibling clustergeist-broker checkout:
;;; qlot exec sbcl --script broker-definition-live.lisp
(require :asdf)
(asdf:load-asd (truename "../clustergeist-broker/clustergeist-broker.asd"))
(asdf:load-asd (truename "cl-slurm-rest.asd"))
(asdf:load-system :clustergeist-broker)
(asdf:load-system "cl-slurm-rest/broker")
(load "../clustergeist-broker/tests/broker-fixture.lisp")
(in-package #:clustergeist-broker)

(defun test-slurm-definition-live ()
  (let ((directory (uiop:run-program '("mktemp" "-d" "/tmp/slurm-definition-test.XXXXXXXX") :output :line))
        (original-answer (symbol-function 'fixture::answer)))
    (unwind-protect
         (progn
           (sb-posix:chmod directory #o750)
           (setf (symbol-function 'fixture::answer)
                 (lambda (fixture wire)
                   (declare (ignore fixture))
                   (assert (equal "GET" (fixture:wire-method wire)))
                   (assert (equal "/slurm/v0.0.44/job/42" (fixture:wire-target wire)))
                   (assert (equal "reader" (cdr (assoc "X-SLURM-USER-NAME" (fixture:wire-headers wire) :test #'string-equal))))
                   (assert (equal "synthetic-token" (cdr (assoc "X-SLURM-USER-TOKEN" (fixture:wire-headers wire) :test #'string-equal))))
                   (values "200 OK"
                            (utf8 "{\"jobs\":[{\"job_id\":42,\"script\":\"export TOKEN=fixture-script\",\"command\":\"run --password=fixture-command\",\"submit_line\":\"sbatch --export=TOKEN=fixture-submit\",\"environment\":[\"API_KEY=fixture-key\"],\"spank_environment\":{\"PASSWORD\":\"fixture-pass\"},\"comment\":\"fixture-comment\",\"admin_comment\":\"fixture-admin\",\"extra\":\"fixture-extra\"}]}")
                           '("Content-Type: application/json"))))
           (fixture:call-with-fixture
            directory
            (lambda (upstream)
              (let ((control (concatenate 'string directory "/control.sock"))
                    (socket (concatenate 'string directory "/broker.sock"))
                    (uid (sb-posix:getuid)))
                (call-with-server
                 directory uid uid
                 (lambda ()
                   (let* ((definition (parse-definition (uiop:read-file-string
                                                        (asdf:system-relative-pathname "cl-slurm-rest" "broker/slurm-v3.json"))))
                          (metadata (profile-metadata "test" definition (fixture:origin upstream)
                                                      "reader" (fixture:certificate upstream)))
                          (record (bind-secret metadata "synthetic-token"))
                          (prepare (call-socket control (obj "command" "prepare" "name" "test") nil))
                          (client (slurm:make-client :base-url "http://broker.invalid"
                                                    :transport (slurm:make-broker-transport "test" :socket-path socket)))
                          (filtered nil))
                     (call-socket control (obj "command" "unlock" "authorization" (getv prepare "authorization")
                                               "record" record "seconds" 60) nil)
                     (multiple-value-bind (body status headers)
                         (handler-bind ((slurm:broker-filtered-response
                                          (lambda (condition)
                                            (setf filtered t)
                                            (muffle-warning condition))))
                           (slurm:slurm-v0044-get-job client 42 :response-mode :raw))
                       (declare (ignore headers))
                       (assert (= 200 status))
                       (assert filtered)
                       (let* ((decoded (decode-json body))
                              (job (aref (getv decoded "jobs") 0)))
                         (assert (= 42 (getv job "job_id")))
                          (dolist (field '("script" "command" "submit_line" "comment" "admin_comment" "extra"))
                            (assert (equal "__REDACTED_BY_CLUSTERGEIST_BROKER__"
                                           (getv job field))))
                          (assert (equal "__REDACTED_BY_CLUSTERGEIST_BROKER__"
                                         (aref (getv job "environment") 0)))
                          (assert (equal "__REDACTED_BY_CLUSTERGEIST_BROKER__"
                                         (getv (getv job "spank_environment") "PASSWORD")))))
                     (assert (= 1 (length (fixture:history upstream)))))))))))
      (setf (symbol-function 'fixture::answer) original-answer)
      (uiop:delete-directory-tree (uiop:ensure-directory-pathname directory) :validate t))))

(test-slurm-definition-live)
(format t "~&Slurm live broker definition test passed.~%")
