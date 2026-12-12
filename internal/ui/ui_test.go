package ui_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/naeemnh/12data/internal/server"
)

func TestDashboardRoutes(t *testing.T) {
	router := server.New(slog.Default())
	for _, tc := range []struct {
		path, mime, contains string
		status               int
	}{
		{"/", "text/html", "/ui/dashboard.js", 200},
		{"/ui/dashboard.js", "javascript", "/alerts?since=", 200},
		{"/ui/dashboard.css", "text/css", ".comparison", 200},
		{"/users/demo/rules/test/backtest", "application/json", "no such endpoint", 404},
	} {
		t.Run(tc.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if rec.Code != tc.status || !strings.Contains(rec.Header().Get("Content-Type"), tc.mime) ||
				!strings.Contains(rec.Body.String(), tc.contains) {
				t.Fatalf("unexpected response: %d %s %.100s", rec.Code, rec.Header(), rec.Body.String())
			}
		})
	}
}
