package web

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun"
)

type failingAccountStore struct {
	cronsun.AccountStore
	getErr    error
	createErr error
}

func (s *failingAccountStore) GetByEmail(ctx context.Context, email string) (*cronsun.Account, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	return nil, cronsun.ErrNotFound
}

func (s *failingAccountStore) Create(ctx context.Context, account *cronsun.Account) error {
	return s.createErr
}

func TestAddAccountMapsUniqueViolationToConflict(t *testing.T) {
	t.Run("concurrent duplicate returns 409", func(t *testing.T) {
		store := &failingAccountStore{createErr: errors.New("UNIQUE constraint failed: accounts.email")}
		installWebRepository(t, &cronsun.Repository{Accounts: store})

		body := `{"role":2,"email":"race@example.com","password":"pass"}`
		req := httptest.NewRequest(http.MethodPut, "/v1/admin/account", strings.NewReader(body))
		rec := httptest.NewRecorder()
		(&Administrator{}).AddAccount(newContext(rec, req))

		require.Equal(t, http.StatusConflict, rec.Code)
		assert.Contains(t, rec.Body.String(), "has been used")
	})

	t.Run("other create error returns 400", func(t *testing.T) {
		store := &failingAccountStore{createErr: errors.New("disk full")}
		installWebRepository(t, &cronsun.Repository{Accounts: store})

		body := `{"role":2,"email":"other@example.com","password":"pass"}`
		req := httptest.NewRequest(http.MethodPut, "/v1/admin/account", strings.NewReader(body))
		rec := httptest.NewRecorder()
		(&Administrator{}).AddAccount(newContext(rec, req))

		require.Equal(t, http.StatusBadRequest, rec.Code)
	})
}
