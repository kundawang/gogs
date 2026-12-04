package web

import (
	"net/http"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/flamego/flamego"
	"unknwon.dev/x/logx"

	"gogs.io/gogs/internal/database"
	"gogs.io/gogs/internal/i18n"
)

// adminOperationLock serializes the maintenance operations of the site. Every
// operation works through the same repositories or users, so two of them must
// never run at the same time, even when different admins start them from
// different tabs. A request that finds the lock taken is answered with 409
// instead of waiting.
var adminOperationLock struct {
	sync.Mutex
	// name is the operation that holds the lock, or empty when the lock is free.
	name string
	// startedAt is when the running operation took the lock.
	startedAt time.Time
}

// tryAcquireAdminOperation takes the lock for the operation. It returns false
// without blocking when another operation already holds it.
func tryAcquireAdminOperation(name string) bool {
	adminOperationLock.Lock()
	defer adminOperationLock.Unlock()

	if adminOperationLock.name != "" {
		return false
	}
	adminOperationLock.name = name
	adminOperationLock.startedAt = time.Now()
	return true
}

// runningAdminOperation returns the name of the operation holding the lock,
// or empty when it is free.
func runningAdminOperation() string {
	adminOperationLock.Lock()
	defer adminOperationLock.Unlock()
	return adminOperationLock.name
}

// releaseAdminOperation frees the lock held by the operation. It is safe to
// call after a failure or a panic, which still unwinds the defer of the
// handler.
func releaseAdminOperation(name string) {
	adminOperationLock.Lock()
	defer adminOperationLock.Unlock()

	if adminOperationLock.name == name {
		adminOperationLock.name = ""
		var zero time.Time
		adminOperationLock.startedAt = zero
	}
}

// adminOperationStatus tells whether a maintenance operation is running, and
// which one, so a refreshed page can show the state another request started.
type adminOperationStatus struct {
	// Running is false when the lock is free, and then Operation and StartedAt
	// are left out of the response.
	Running   bool       `json:"running"`
	Operation string     `json:"operation,omitempty"`
	StartedAt *time.Time `json:"startedAt,omitempty"`
}

func getAdminOperationStatus() (statusCode int, resp *adminOperationStatus, err error) {
	adminOperationLock.Lock()
	defer adminOperationLock.Unlock()

	resp = &adminOperationStatus{Running: adminOperationLock.name != ""}
	if resp.Running {
		resp.Operation = adminOperationLock.name
		startedAt := adminOperationLock.startedAt
		resp.StartedAt = &startedAt
	}
	return http.StatusOK, resp, nil
}

func postAdminOperation(logger *logx.Logger, c flamego.Context, l i18n.Locale, admin *database.User) (statusCode int, resp any, err error) {
	name := c.Param("name")
	op, ok := adminOperations[name]
	if !ok {
		// Unknown operations never reach the lock.
		return http.StatusNotFound, nil, errors.New("operation not found")
	}
	// The admin gate keeps users who are not admins out before the handler can
	// take the lock.
	if !tryAcquireAdminOperation(name) {
		return http.StatusConflict, &bindingErrorResponse{
			Error: l.Tr("admin::dashboard.operation_in_progress", "operation", runningAdminOperation()),
		}, nil
	}
	// The deferred release runs on every way out of the handler, including a
	// canceled request and a recovered panic.
	defer releaseAdminOperation(name)

	if err = op.run(c.Request().Context(), logger); err != nil {
		logger.Error("Failed to run admin operation", "operation", name, "error", err)
		// Admins need the reason to fix what failed, e.g., the repository that
		// could not be collected.
		return http.StatusInternalServerError, &bindingErrorResponse{Error: err.Error()}, nil
	}
	logger.Debug("Admin operation run", "operation", name, "adminName", admin.Name)
	return http.StatusOK, &adminMessage{Message: l.Tr(op.successKey)}, nil
}
