package cronsun

import (
	"context"
	"time"
)

const (
	CollAccount = "account"

	accountEmailField = "email"
)

type Account struct {
	ID       string     `json:"id"`
	Role     Role       `json:"role"`
	Email    string     `json:"email"`
	Password string     `json:"password"`
	Salt     string     `json:"salt"`
	Status   UserStatus `json:"status"`
	Session  string     `json:"-"`
	// If true, role and status are unchangeable, email and password can be change by it self only.
	Unchangeable bool      `json:"-"`
	CreateTime   time.Time `json:"createTime"`
}

type Role int

const (
	Administrator Role = 1
	Developer     Role = 2
	Reporter      Role = 3
)

func (r Role) Defined() bool {
	switch r {
	case Administrator, Developer, Reporter:
		return true
	}
	return false
}

func (r Role) String() string {
	switch r {
	case Administrator:
		return "Administrator"
	case Developer:
		return "Developer"
	case Reporter:
		return "Reporter"
	}
	return "Undefined"
}

type UserStatus int

const (
	UserBanned  UserStatus = -1
	UserActived UserStatus = 1
)

func (s UserStatus) Defined() bool {
	switch s {
	case UserBanned, UserActived:
		return true
	}
	return false
}

func defaultAccountStore() (AccountStore, error) {
	repo := DefaultRepository()
	if repo == nil || repo.Accounts == nil {
		return nil, ErrNotInitialized
	}
	return repo.Accounts, nil
}

func GetAccounts(query AccountQuery) (list []*Account, err error) {
	store, err := defaultAccountStore()
	if err != nil {
		return nil, err
	}
	return store.List(context.Background(), query)
}

func GetAccountByEmail(email string) (u *Account, err error) {
	store, err := defaultAccountStore()
	if err != nil {
		return nil, err
	}
	return store.GetByEmail(context.Background(), email)
}

func CreateAccount(u *Account) error {
	if u.CreateTime.IsZero() {
		u.CreateTime = time.Now()
	}
	store, err := defaultAccountStore()
	if err != nil {
		return err
	}
	return store.Create(context.Background(), u)
}

func UpdateAccount(email string, update AccountUpdate) error {
	store, err := defaultAccountStore()
	if err != nil {
		return err
	}
	return store.Update(context.Background(), email, update)
}

func BanAccount(email string) error {
	store, err := defaultAccountStore()
	if err != nil {
		return err
	}
	return store.Ban(context.Background(), email)
}

func EnsureAccountIndex() error {
	store, err := defaultAccountStore()
	if err != nil {
		return err
	}
	return store.EnsureIndex(context.Background())
}
