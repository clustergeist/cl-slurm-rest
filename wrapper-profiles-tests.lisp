(in-package #:slurm-wrapper)

(defun fixture-settings (text)
  (uiop:with-temporary-file (:stream out :pathname file)
    (write-string text out)
    :close-stream
    (load-settings file)))

(defun check-invalid-settings ()
  (dolist (text '("" "()" "nil" "() ()" "(:mode #.:admin)" "#1=(:mode #1#)" "(:mode . :read)"
                  "(:mode :invalid)" "(:mode :read :mode :write)" "(:extra 1)"
                  "(:auth nil)" "(:auth ())" "(:auth :native)" "(:auth (:mode))"
                  "(:auth (:mode nil))" "(:auth (:mode :none))" "(:auth (:mode \"native\"))"
                  "(:auth (:mode :native :extra t))" "(:auth (:mode :native :mode :broker))"
                  "(:auth (:mode :broker) :auth (:mode :native))"
                  "(:auth (:mode :broker) :profile :a :profiles ((:a) (:a)))"
                  "(:auth (:mode :broker) :profile :a :profiles ((:b)))"
                  "(:auth (:mode :broker) :profile :a :profiles ((:a :auth :direct-jwt)))"
                  "(:auth (:mode :broker) :profile :a :profiles ((:a :key-file \"/private.example/key\")))"
                  "(:max-bytes 511)" "(:output :native)" "(:profile :one)"
                  "(:profiles ((:one :base-url \"https://private.example\" :auth :none)))"
                  "(:profile :one :profiles ((:two :base-url \"https://private.example\" :auth :none)))"
                  "(:profile :one :profiles ((:one :base-url \"https://private.example\" :auth :none) (:two)))"
                  "(:profile :one :profiles ((:one :base-url \"http://a\" :auth :none) (:one :base-url \"http://b\" :auth :none)))"
                  "(:profile :environment :profiles ((:environment :base-url \"http://a\" :auth :none)))"
                  "(:profile :reset :profiles ((:reset :base-url \"http://a\" :auth :none)))"))
    (assert (handler-case (progn (fixture-settings text) nil)
              (invalid-argument (condition) (not (search "private.example" (princ-to-string condition)))))))
  (dolist (options '("" ":auth :none :read-timeout 0" ":auth :none :auth :none"
                     ":auth :none :jwt-scheme :slurm" ":auth :none :ping-format :unexpected"
                     ":auth :direct-jwt :jwt-scheme :bearer :user-name \"private.example\""
                     ":auth :direct-jwt :jwt nil" ":auth :none :transport nil"))
    (let ((text (format nil "(:profile :a :profiles ((:a :base-url \"https://private.example\" ~A)))" options)))
      (assert (handler-case (progn (fixture-settings text) nil)
                (invalid-argument (condition) (not (search "private.example" (princ-to-string condition))))))))
  (dolist (url '("http://remote.example" "https://a/slurm/v0.0.44" "https://a/v0.0.44"
                 "https://a/slurmdb" "https://a/prefix/openapi.json"))
    (let ((text (format nil "(:profile :a :profiles ((:a :base-url ~S :auth :direct-jwt :allow-loopback-http t)))" url)))
      (assert (handler-case (progn (fixture-settings text) nil) (invalid-argument () t))))))

(defun check-named-settings ()
  (let* ((settings (fixture-settings
                    "(:auth (:mode :native) :mode :admin :output :raw :max-bytes 512 ; one target and a tunnel
                      :profile :lab :profiles
                      ((:lab :auth :none :base-url \"https://lab.example/prefix\" :ping-format :gateway-compact)
                       (:tunnel :base-url \"http://127.0.0.1\" :auth :direct-jwt :allow-loopback-http t)))"))
         (reads 0))
    (assert (eq :native (settings-auth-mode settings)))
    (assert (eq :admin (settings-mode settings)))
    (assert (eq :raw (settings-output settings)))
    (assert (= 512 (settings-max-bytes settings)))
    (assert (eq :lab (settings-profile settings)))
    (assert (equal '(:lab :tunnel) (settings-profile-names settings)))
    (assert (not (search "lab.example" (princ-to-string settings))))
    (assert (handler-case (progn (profile-session settings :environment) nil) (invalid-argument () t)))
    (let ((session (profile-session settings :tunnel
                                    :getenv (lambda (name) (assert (equal name "SLURM_JWT")) (incf reads) nil)
                                    :transport (lambda (&rest args) (declare (ignore args)) (error "Unexpected request.")))))
      (assert (zerop reads))
      (let ((outcomes (system-ping session :service :controller :output :native)))
        (assert (typep (outcome-error (aref outcomes 0)) 'slurm:credential-error)))
      (assert (= 1 reads)))
    (dolist (name '(:ping :health :version :capabilities))
      (let ((descriptor (find-operation :system name)))
        (assert (equal '(:format :gateway-compact) (profile-arguments settings :lab descriptor nil)))
        (assert (equal '(:format :native) (profile-arguments settings :lab descriptor '(:format :native))))))
    (assert (null (profile-arguments settings :lab (find-operation :system :reconfigure) nil)))
    (let ((requests 0) (descriptor (find-operation :system :ping)))
      (flet ((mock (method url headers body connect read mode)
               (declare (ignore method headers body mode))
               (assert (string= url "https://lab.example/prefix/slurm/v0.0.44/ping/"))
               (assert (and (= connect 10) (= read 30)))
               (incf requests)
               (values "{\"responding\":true}" 200 nil)))
        (assert (handler-case (progn (invoke-profile settings :lab descriptor nil :max-bytes 512 :transport #'mock) nil)
                  (invalid-argument () t)))
        (assert (zerop requests))
        (assert (search "\"up\"" (invoke-profile settings :lab descriptor "{\"service\":\"controller\"}" :transport #'mock)))
        (assert (= 1 requests))))))

(defun check-native-tls-settings ()
  ;; Test the same profile before and after removing its TLS fixture.
  (let (text)
    (let ((path (uiop:with-temporary-file (:stream out :pathname file)
                  (write-line "fixture" out)
                  :close-stream
                  (setf text (format nil "(:auth (:mode :native) :profile :a :profiles
                                          ((:a :base-url \"https://a\" :certificate-file ~S :key-file ~S)))"
                                     (namestring file) (namestring file)))
                  (assert (eq :gateway-mtls (session-auth (profile-session (fixture-settings text) :a))))
                  file)))
      (assert (eq :native (settings-auth-mode (load-settings path))))
      (assert (handler-case (progn (fixture-settings text) nil) (invalid-argument () t))))))

(defun check-broker-settings ()
  (dolist (text '("(:auth (:mode :broker))"
                  "(:auth (:mode :broker) :profile :east :profiles ((:east) (:west)))"))
    (let ((settings (fixture-settings text)) (calls 0))
      (assert (eq :broker (settings-auth-mode settings)))
      (flet ((unexpected (&rest args) (declare (ignore args)) (incf calls)))
        (dolist (name (settings-profile-names settings))
          (assert (handler-case
                      (progn (profile-session settings name :getenv #'unexpected :transport #'unexpected) nil)
                    (broker-auth-unimplemented () t)))
          (assert (handler-case
                      (progn (invoke-profile settings name (find-operation :system :ping) nil
                                             :transport #'unexpected) nil)
                    (broker-auth-unimplemented () t))))
        (assert (zerop calls))))))

(defun check-broker-native-boundary ()
  ;; Instrument these functions only in this serial test and always restore them.
  (let* ((symbols '(profile-base-url-p profile-options environment-session
                    environment-token-provider make-session slurm:make-client
                    slurm:make-tls-transport slurm::tls-file))
         (originals (mapcar #'symbol-function symbols))
         (calls nil))
    (unwind-protect
         (progn
           (loop for symbol in symbols for original in originals do
             (setf (symbol-function symbol)
                   (let ((name symbol) (function original))
                     (lambda (&rest arguments)
                       (push name calls)
                       (apply function arguments)))))
           (dolist (text '("(:auth (:mode :broker))"
                           "(:auth (:mode :broker) :profile :east :profiles ((:east)))"))
             (setf calls nil)
             (let ((settings (fixture-settings text)))
               (assert (null calls))
               (dolist (name (settings-profile-names settings))
                 (assert (handler-case (progn (profile-session settings name) nil)
                           (broker-auth-unimplemented () t)))
                 (assert (null calls))
                 (assert (handler-case
                             (progn (invoke-profile settings name (find-operation :system :ping) nil) nil)
                           (broker-auth-unimplemented () t)))
                 ;; Argument validation legitimately looks up the profile before the guard.
                 (assert (every (lambda (call) (eq call 'profile-options)) calls))
                 (setf calls nil))))
           ;; Positive controls show each probe is reached in native mode.
           (uiop:with-temporary-file (:stream out :pathname path)
             (write-string "fixture" out)
             :close-stream
             (fixture-settings
              (format nil "(:profile :a :profiles ((:a :base-url \"https://a\" :auth :direct-jwt :ca-file ~S)))"
                      (namestring path))))
           (profile-session (load-settings nil) :environment
                            :getenv (lambda (name)
                                      (cond ((string= name "SLURM_AUTH") "none")
                                            ((string= name "SLURM_BASE_URL") "http://localhost"))))
           (dolist (symbol symbols) (assert (member symbol calls))))
      (loop for symbol in symbols for original in originals do
        (setf (symbol-function symbol) original)))))

(defun run-profile-tests ()
  (let ((settings (load-settings nil)))
    (assert (eq :native (settings-auth-mode settings)))
    (assert (eq :native (settings-auth-mode (fixture-settings "(:mode :write)"))))
    (assert (eq :read (settings-mode settings)))
    (assert (eq :environment (settings-profile settings)))
    (assert (equal '(:environment) (settings-profile-names settings)))
    (assert (eq :human-readable (settings-output settings)))
    (assert (= 4096 (settings-max-bytes settings)))
    (assert (eq :none (session-auth
                       (profile-session settings :environment
                                        :getenv (lambda (name)
                                                  (cond ((string= name "SLURM_AUTH") "none")
                                                        ((string= name "SLURM_BASE_URL") "http://localhost"))))))))
  (check-invalid-settings)
  (check-named-settings)
  (check-native-tls-settings)
  (check-broker-settings)
  (check-broker-native-boundary)
  (format t "Slurm wrapper profile tests passed.~%")
  t)
