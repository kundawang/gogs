package web

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"unknwon.dev/x/logx"

	"gogs.io/gogs/internal/database"
)

// adminRequest makes a JSON request to the routing handler, authenticated as
// the given user when one is provided.
func adminRequest(t *testing.T, handler http.Handler, method, path string, user *database.User) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(method, path, strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "application/json")
	if user != nil {
		req = req.WithContext(context.WithValue(req.Context(), testUserKey{}, user))
	}
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	return resp
}

// blockableFakeOperation registers a maintenance operation that blocks until
// its release channel is closed, and restores the previous entry when the test
// ends. It returns the channel that unblocks it and the count of its runs.
func blockableFakeOperation(t *testing.T, name string) (release chan struct{}, runs *atomic.Int32) {
	t.Helper()

	release = make(chan struct{})
	runs = new(atomic.Int32)
	previous, had := adminOperations[name]
	adminOperations[name] = struct {
		run        func(ctx context.Context, logger *logx.Logger) error
		successKey string
	}{
		run: func(ctx context.Context, _ *logx.Logger) error {
			runs.Add(1)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		successKey: "admin::dashboard.git_gc_repos_success",
	}
	t.Cleanup(func() {
		if had {
			adminOperations[name] = previous
		} else {
			delete(adminOperations, name)
		}
		// Unblock a handler still waiting on the channel.
		select {
		case <-release:
		default:
			close(release)
		}
		// A test that fails before releasing would otherwise keep every later
		// test out of the lock.
		releaseAdminOperation(name)
	})
	return release, runs
}

func TestAdminOperationMutex(t *testing.T) {
	handler, err := newTestRoutingHandler(t)
	require.NoError(t, err)

	admin := &database.User{ID: 101, IsAdmin: true, IsActive: true, Name: "root"}
	nonAdmin := &database.User{ID: 102, IsAdmin: false, IsActive: true, Name: "alice"}

	const opA = "fake-block-a"
	const opB = "fake-block-b"
	releaseA, runsA := blockableFakeOperation(t, opA)
	releaseB, runsB := blockableFakeOperation(t, opB)

	pathA := "/api/web/admin/operations/" + opA
	pathB := "/api/web/admin/operations/" + opB
	statusPath := "/api/web/admin/operations"

	// Unknown operations and users who are not admins never take the lock.
	t.Run("unknown and unauthorized do not lock", func(t *testing.T) {
		resp := adminRequest(t, handler, http.MethodPost, "/api/web/admin/operations/no-such-operation", admin)
		assert.Equal(t, http.StatusNotFound, resp.Code, "response: %s", resp.Body)

		resp = adminRequest(t, handler, http.MethodPost, pathA, nonAdmin)
		assert.Equal(t, http.StatusForbidden, resp.Code, "response: %s", resp.Body)
		resp = adminRequest(t, handler, http.MethodPost, pathA, nil)
		assert.Equal(t, http.StatusUnauthorized, resp.Code, "response: %s", resp.Body)

		resp = adminRequest(t, handler, http.MethodGet, statusPath, admin)
		require.Equal(t, http.StatusOK, resp.Code, "response: %s", resp.Body)
		var status adminOperationStatus
		require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &status))
		assert.False(t, status.Running)
		assert.Empty(t, status.Operation)
	})

	// Two requests start different maintenance operations at the same time.
	// Only one runs, the other is told which operation holds the lock.
	t.Run("concurrent requests run once and conflict", func(t *testing.T) {
		var firstDone sync.WaitGroup
		firstDone.Add(1)
		go func() {
			defer firstDone.Done()
			resp := adminRequest(t, handler, http.MethodPost, pathA, admin)
			assert.Equal(t, http.StatusOK, resp.Code, "response: %s", resp.Body)
		}()

		// Wait until operation A holds the lock and is blocked.
		require.Eventually(t, func() bool {
			return runningAdminOperation() == opA
		}, time.Second, 10*time.Millisecond)

		// The state survives a new request, like refreshing the page.
		resp := adminRequest(t, handler, http.MethodGet, statusPath, admin)
		require.Equal(t, http.StatusOK, resp.Code, "response: %s", resp.Body)
		var status adminOperationStatus
		require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &status))
		assert.True(t, status.Running)
		assert.Equal(t, opA, status.Operation)
		require.NotNil(t, status.StartedAt)
		assert.False(t, status.StartedAt.IsZero())

		// The same operation again and a different one are both turned away with
		// 409 naming the running operation. The test localizer does not load the
		// locale files, so Tr answers with the key of the message.
		for _, path := range []string{pathA, pathB} {
			resp = adminRequest(t, handler, http.MethodPost, path, admin)
			require.Equal(t, http.StatusConflict, resp.Code, "response: %s, path: %s", resp.Body, path)
			var body bindingErrorResponse
			require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &body), path)
			assert.Equal(t, "admin::dashboard.operation_in_progress", body.Error, path)
		}
		assert.Equal(t, int32(1), runsA.Load())
		assert.Equal(t, int32(0), runsB.Load())

		// After the first operation finishes and releases the lock, a retry runs.
		close(releaseA)
		firstDone.Wait()
		require.Eventually(t, func() bool { return runningAdminOperation() == "" }, time.Second, 10*time.Millisecond)

		// The request is synchronous, so unblock the operation before sending it.
		close(releaseB)
		resp = adminRequest(t, handler, http.MethodPost, pathB, admin)
		require.Equal(t, http.StatusOK, resp.Code, "response: %s", resp.Body)
		assert.Equal(t, int32(1), runsA.Load())
		assert.Equal(t, int32(1), runsB.Load())
		require.Eventually(t, func() bool { return runningAdminOperation() == "" }, time.Second, 10*time.Millisecond)
	})

	// A failed operation still unwinds the deferred release, so the next
	// request takes the lock and runs.
	t.Run("failure releases the lock", func(t *testing.T) {
		const failOp = "fake-fail"
		previous, had := adminOperations[failOp]
		adminOperations[failOp] = struct {
			run        func(ctx context.Context, logger *logx.Logger) error
			successKey string
		}{
			run:        func(context.Context, *logx.Logger) error { return errors.New("boom") },
			successKey: "admin::dashboard.git_gc_repos_success",
		}
		t.Cleanup(func() {
			if had {
				adminOperations[failOp] = previous
			} else {
				delete(adminOperations, failOp)
			}
			releaseAdminOperation(failOp)
		})

		resp := adminRequest(t, handler, http.MethodPost, "/api/web/admin/operations/"+failOp, admin)
		assert.Equal(t, http.StatusInternalServerError, resp.Code, "response: %s", resp.Body)
		var body bindingErrorResponse
		require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &body))
		assert.Equal(t, "boom", body.Error)
		assert.Empty(t, runningAdminOperation(), "lock held after a failure")

		// The lock is free for the next operation.
		const afterFailOp = "fake-after-fail"
		unblock, runs := blockableFakeOperation(t, afterFailOp)
		close(unblock)
		resp = adminRequest(t, handler, http.MethodPost, "/api/web/admin/operations/"+afterFailOp, admin)
		assert.Equal(t, http.StatusOK, resp.Code, "response: %s", resp.Body)
		assert.Equal(t, int32(1), runs.Load())
		assert.Empty(t, runningAdminOperation())
	})

	// A recovered panic still unwinds the deferred release, so the lock is free
	// for the next request.
	t.Run("panic releases the lock", func(t *testing.T) {
		const panicOp = "fake-panic"
		previous, had := adminOperations[panicOp]
		adminOperations[panicOp] = struct {
			run        func(ctx context.Context, logger *logx.Logger) error
			successKey string
		}{
			run:        func(context.Context, *logx.Logger) error { panic("boom") },
			successKey: "admin::dashboard.git_gc_repos_success",
		}
		t.Cleanup(func() {
			if had {
				adminOperations[panicOp] = previous
			} else {
				delete(adminOperations, panicOp)
			}
			releaseAdminOperation(panicOp)
		})

		resp := adminRequest(t, handler, http.MethodPost, "/api/web/admin/operations/"+panicOp, admin)
		assert.Equal(t, http.StatusInternalServerError, resp.Code, "response: %s", resp.Body)
		assert.Empty(t, runningAdminOperation(), "lock held after a panic")

		resp = adminRequest(t, handler, http.MethodGet, statusPath, admin)
		var status adminOperationStatus
		require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &status))
		assert.False(t, status.Running)
	})

	// Giving up the request cancels its context, and the deferred release still
	// frees the lock.
	t.Run("canceled request releases the lock", func(t *testing.T) {
		const cancelOp = "fake-cancel"
		_, runs := blockableFakeOperation(t, cancelOp)

		ctx, cancel := context.WithCancel(context.WithValue(t.Context(), testUserKey{}, admin))
		req := httptest.NewRequest(http.MethodPost, "/api/web/admin/operations/"+cancelOp, strings.NewReader(`{}`)).
			WithContext(ctx)
		req.Header.Set("Content-Type", "application/json")
		done := make(chan struct{})
		go func() {
			resp := httptest.NewRecorder()
			handler.ServeHTTP(resp, req)
			assert.Equal(t, http.StatusInternalServerError, resp.Code, "response: %s", resp.Body)
			close(done)
		}()

		require.Eventually(t, func() bool { return runs.Load() == 1 }, time.Second, 10*time.Millisecond)
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("canceled request did not end")
		}
		assert.Empty(t, runningAdminOperation(), "lock held after cancellation")
	})
}
