package web

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
)

type stubStatStore struct {
	cronsun.StatStore

	jobStat   *cronsun.StatExecuted
	jobStatEr error
	daily     []*cronsun.StatExecuted
	dailyErr  error
}

func (s *stubStatStore) JobStat(ctx context.Context) (*cronsun.StatExecuted, error) {
	if s.jobStatEr != nil {
		return nil, s.jobStatEr
	}
	if s.jobStat == nil {
		return nil, cronsun.ErrNotFound
	}
	return s.jobStat, nil
}

func (s *stubStatStore) JobDailyStats(ctx context.Context, begin, end time.Time) ([]*cronsun.StatExecuted, error) {
	if s.dailyErr != nil {
		return nil, s.dailyErr
	}
	return s.daily, nil
}

type stubCountJobStore struct {
	cronsun.JobStore

	count    int64
	countErr error
}

func (s *stubCountJobStore) Count(ctx context.Context) (int64, error) {
	if s.countErr != nil {
		return 0, s.countErr
	}
	return s.count, nil
}

func callOverview() *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/v1/info/overview", nil)
	rec := httptest.NewRecorder()
	(&Info{}).Overview(newContext(rec, req))
	return rec
}

func TestOverviewPropagatesStoreErrors(t *testing.T) {
	t.Run("job stat error", func(t *testing.T) {
		installWebRepository(t, &cronsun.Repository{
			Stats: &stubStatStore{jobStatEr: errors.New("stat db down")},
			Jobs:  &stubCountJobStore{count: 1},
		})
		rec := callOverview()
		assert.Equal(t, http.StatusInternalServerError, rec.Code)
		assert.Contains(t, rec.Body.String(), "stat db down")
	})

	t.Run("daily stat error", func(t *testing.T) {
		installWebRepository(t, &cronsun.Repository{
			Stats: &stubStatStore{dailyErr: errors.New("daily db down")},
			Jobs:  &stubCountJobStore{count: 1},
		})
		rec := callOverview()
		assert.Equal(t, http.StatusInternalServerError, rec.Code)
		assert.Contains(t, rec.Body.String(), "daily db down")
	})

	t.Run("job count error", func(t *testing.T) {
		installWebRepository(t, &cronsun.Repository{
			Stats: &stubStatStore{},
			Jobs:  &stubCountJobStore{countErr: errors.New("count db down")},
		})
		rec := callOverview()
		assert.Equal(t, http.StatusInternalServerError, rec.Code)
		assert.Contains(t, rec.Body.String(), "count db down")
	})

	t.Run("missing stat is treated as empty", func(t *testing.T) {
		installWebRepository(t, &cronsun.Repository{
			Stats: &stubStatStore{},
			Jobs:  &stubCountJobStore{count: 3},
		})
		rec := callOverview()
		require.Equal(t, http.StatusOK, rec.Code)
		assert.Contains(t, rec.Body.String(), `"totalJobs":3`)
		assert.Contains(t, rec.Body.String(), `"jobExecuted":null`)
	})
}
