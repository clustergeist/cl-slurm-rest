(in-package #:slurm-lode)

(defun test-slurm-context ()
  ;; Exercise the host's actual request and contribution types offline.
  (let ((conversation (make-instance 'autolith::conversation
                                     :identifier "child" :parent-identifier "parent"
                                     :pathname (merge-pathnames "removed-child.sexp" (uiop:temporary-directory)))))
    (flet ((context (name)
             (slurm-context
              (make-instance 'autolith::request-context
                             :conversation conversation
                             :tool-namespaces (vector (autolith::json-object "name" name))))))
      (conversation-settings "child" :parent-id "parent")
      (assert (null (context "other")))
      (set-conversation-settings "parent" :mode :reset :profile :reset)
      (let ((text (autolith::context-contribution-instruction (context "slurm"))))
        (assert (search "profile=west" text))
        (assert (search "mode=admin" text))
        (assert (not (search "example.org" text))))
      (conversation-settings "next" :parent-id "parent")
      (assert (null (gethash "child" *overrides*))))))

(defun test-concurrent-intent ()
  (let ((table *overrides*) (config *settings*))
    (flet ((select-intent (id mode profile)
             (let ((*overrides* table) (*settings* config))
               (set-conversation-settings id :mode mode :profile profile))))
      (let ((a (sb-thread:make-thread #'select-intent :arguments '("a" :write :west)))
            (b (sb-thread:make-thread #'select-intent :arguments '("b" :admin :east))))
        (sb-thread:join-thread a)
        (sb-thread:join-thread b)))
    (assert (equal '(:mode :write :profile :west) (conversation-settings "a")))
    (assert (equal '(:mode :admin :profile :east) (conversation-settings "b")))))

(defun test-reload-snapshots (old-settings new-path)
  ;; Suspend the first lookup after capturing the old settings object.
  (let* ((original-settings (symbol-function 'settings))
         (original-line (symbol-function 'intent-line))
         (original-conversation (symbol-function 'autolith::application-conversation))
         (original-present (symbol-function 'autolith::application-present-document))
         (saved-global (sb-ext:symbol-global-value '*settings*))
         (entered (sb-thread:make-semaphore))
         (resume (sb-thread:make-semaphore))
         (start (sb-thread:make-semaphore))
         (target nil) (first-lookup t) (lines nil) (worker nil) (reloader nil) (worker-error nil)
         (overrides *overrides*)
         (conversation (make-instance 'autolith::conversation :identifier "snapshot"
                                      :parent-identifier nil :pathname nil))
         (request (make-instance 'autolith::request-context
                                 :conversation conversation
                                 :tool-namespaces (vector (autolith::json-object "name" "slurm")))))
    (unwind-protect
         (progn
           (setf (symbol-function 'settings)
                 (lambda ()
                   (let ((value (funcall original-settings)))
                     (when (and (eq sb-thread:*current-thread* target) first-lookup)
                       (setf first-lookup nil)
                       (sb-thread:signal-semaphore entered)
                       (assert (sb-thread:wait-on-semaphore resume :timeout 5)))
                     value))
                 (symbol-function 'intent-line)
                 (lambda (intent config)
                   (let ((line (funcall original-line intent config)))
                     (push line lines)
                     line))
                 (symbol-function 'autolith::application-conversation)
                 (lambda (application) (declare (ignore application)) conversation)
                 (symbol-function 'autolith::application-present-document)
                 (lambda (&rest args) (declare (ignore args)) nil))
           (dolist (operation (list (lambda () (slurm-context request))
                                    (lambda () (command-handler :status nil))))
             (setf (sb-ext:symbol-global-value '*settings*) old-settings
                   first-lookup t lines nil)
             (setf worker (sb-thread:make-thread
                           (lambda ()
                             (handler-case
                                 (progn
                                   (assert (sb-thread:wait-on-semaphore start :timeout 5))
                                   (let ((*overrides* overrides))
                                     (funcall operation)
                                     (funcall operation)))
                               (error (condition)
                                 (setf worker-error condition)
                                 (sb-thread:signal-semaphore entered))))))
             (setf target worker)
             (sb-thread:signal-semaphore start)
             (assert (sb-thread:wait-on-semaphore entered :timeout 5))
             (setf reloader
                   (sb-thread:make-thread
                    (lambda ()
                      (handler-case
                          (progn (let ((*settings-file* new-path)) (reload-settings)) nil)
                        (error (condition) condition)))))
             (let ((error (sb-thread:join-thread reloader :timeout 5)))
               (setf reloader nil)
               (when error (error error)))
             (sb-thread:signal-semaphore resume)
             (sb-thread:join-thread worker :timeout 5)
             (when worker-error (error worker-error))
             (setf worker nil target nil)
             (assert (= 2 (length lines)))
             (destructuring-bind (new old) lines
               (assert (search "profile=east" old))
               (assert (search "mode=read" old))
               (assert (not (search "unavailable" old)))
               (assert (search "profile=west" new))
               (assert (search "mode=admin" new))
               (assert (not (search "unavailable" new))))))
      (sb-thread:signal-semaphore start)
      (sb-thread:signal-semaphore resume)
      (dolist (thread (list worker reloader))
        (when thread
          (when (sb-thread:thread-alive-p thread)
            (sb-thread:terminate-thread thread))
          (ignore-errors (sb-thread:join-thread thread :timeout 5))))
      (setf (symbol-function 'settings) original-settings
            (symbol-function 'intent-line) original-line
            (symbol-function 'autolith::application-conversation) original-conversation
            (symbol-function 'autolith::application-present-document) original-present
            (sb-ext:symbol-global-value '*settings*) saved-global))))

(defun test-reload-snapshot-configurations ()
  (uiop:with-temporary-file (:stream old-out :pathname old-path)
    (write '(:mode :read :profile :east :profiles ((:east :auth :none :base-url "https://east.example")))
           :stream old-out)
    :close-stream
    (uiop:with-temporary-file (:stream new-out :pathname new-path)
      (write '(:mode :admin :profile :west :profiles ((:west :auth :none :base-url "https://west.example")))
             :stream new-out)
      :close-stream
      (let ((*overrides* (make-hash-table :test #'equal)))
        (test-reload-snapshots (slurm-wrapper:load-settings old-path) new-path)))))

(defun run-command-tests ()
  (uiop:with-temporary-file (:stream out :pathname path)
    (test-reload-snapshot-configurations)
    (write '(:profile :east :profiles ((:east :auth :none :base-url "https://east.example.org")
                                       (:west :auth :none :base-url "https://west.example.org")))
           :stream out)
    :close-stream
    (let ((*overrides* (make-hash-table :test #'equal))
          (*settings* (slurm-wrapper:load-settings path)))
      (test-concurrent-intent)
      (set-conversation-settings "parent" :mode :admin :profile :west)
      (set-conversation-settings "reader" :mode :read)
      (assert (equal '(:mode :read :profile :west)
                     (conversation-settings "reader" :parent-id "parent")))
      (dolist (invalid '((:mode nil) (:mode :write :profile :unknown)))
        (assert (handler-case (progn (apply #'set-conversation-settings "parent" invalid) nil)
                  (slurm-wrapper:invalid-argument () t))))
      (assert (equal '(:mode :admin :profile :west) (conversation-settings "parent")))
      (test-slurm-context)
      (set-conversation-settings "parent" :profile :reset :mode :reset)
      (assert (equal '(:mode :read :profile :east) (conversation-settings "parent")))
      (assert (equal '(:mode :read :profile :west)
                     (conversation-settings "reader" :parent-id "parent")))
      (setf *settings* (slurm-wrapper:load-settings nil))
      (assert (eq :west (getf (conversation-settings "reader") :profile)))
      (assert (eq :environment (getf (set-conversation-settings "reader" :profile :reset) :profile)))))
  t)
