package integrationtests

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// operationStatus is the response of GET /api/web/admin/operations.
type operationStatus struct {
	Running   bool       `json:"running"`
	Operation string     `json:"operation"`
	StartedAt *time.Time `json:"startedAt"`
}

func fetchOperationStatus(t *testing.T, admin *client) operationStatus {
	t.Helper()

	var status operationStatus
	admin.doJSON(http.MethodGet, "/api/web/admin/operations", nil, http.StatusOK, &status)
	return status
}

// TestAdminOperationMutex starts two maintenance operations at the same time
// from separate requests. The server runs one at a time, answers the other
// with 409 and the name of the running operation, keeps the state queryable
// while it runs, and lets the retry through once the lock is released.
//
// Like TestAdminOperations it does not run in parallel, because the lock and
// the operations act on every repository, including the ones other tests use.
func TestAdminOperationMutex(t *testing.T) {
	admin, nonAdmin, anonymous := adminClients(t)

	// The status route is part of the admin panel, so others are turned away.
	adminAssertTurnedAway(t, nonAdmin, anonymous, http.MethodGet, "/api/web/admin/operations", nil)

	// Seed enough repositories with loose objects that collecting their garbage
	// takes long enough for another request to race it.
	owner := seedUser(t, CreateUserOptions{})
	for range 12 {
		seedRepository(t, owner.ID, CreateRepositoryOptions{AutoInit: true})
	}

	firstDone := make(chan struct{})
	var firstStatus int
	var firstBody []byte
	go func() {
		defer close(firstDone)
		firstStatus, firstBody = admin.do(http.MethodPost, "/api/web/admin/operations/git-gc-repos", adminNoBody)
	}()

	// Wait for the server to report the running operation, as a refreshed page
	// would read it.
	var status operationStatus
	require.Eventually(t, func() bool {
		status = fetchOperationStatus(t, admin)
		return status.Running
	}, 30*time.Second, 50*time.Millisecond)
	assert.Equal(t, "git-gc-repos", status.Operation)
	require.NotNil(t, status.StartedAt)
	assert.False(t, status.StartedAt.IsZero())

	// A second operation, started while the first one runs, is not run. It is
	// turned away with 409 that names the operation holding the lock.
	code, body := admin.do(http.MethodPost, "/api/web/admin/operations/delete-repo-archives", adminNoBody)
	require.Equal(t, http.StatusConflict, code, "response: %s", body)
	var conflict struct {
		Error string `json:"error"`
	}
	require.NoError(t, json.Unmarshal(body, &conflict))
	assert.Contains(t, conflict.Error, "git-gc-repos")
	assert.Contains(t, conflict.Error, "Another maintenance operation is running")

	// The first request still holds the lock, and finishes successfully.
	select {
	case <-firstDone:
	case <-time.After(60 * time.Second):
		t.Fatal("git-gc-repos did not finish")
	}
	require.Equal(t, http.StatusOK, firstStatus, "response: %s", firstBody)
	var success struct {
		Message string `json:"message"`
	}
	require.NoError(t, json.Unmarshal(firstBody, &success))
	assert.Equal(t, "Collected garbage in all repositories.", success.Message)

	// The lock is released, so the operation that lost the race now runs.
	require.Eventually(t, func() bool {
		return !fetchOperationStatus(t, admin).Running
	}, 10*time.Second, 50*time.Millisecond)
	code, body = admin.do(http.MethodPost, "/api/web/admin/operations/delete-repo-archives", adminNoBody)
	require.Equal(t, http.StatusOK, code, "response: %s", body)
	assert.False(t, fetchOperationStatus(t, admin).Running)

	// An unknown operation still answers 404 and never takes the lock.
	code, body = admin.do(http.MethodPost, "/api/web/admin/operations/no-such-operation", adminNoBody)
	assert.Equal(t, http.StatusNotFound, code, "response: %s", body)
	assert.False(t, fetchOperationStatus(t, admin).Running)
}
