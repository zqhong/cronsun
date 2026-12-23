package web

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/mux"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/log"
)

type Administrator struct{}

func adminAuthHandler(ctx *Context) (abort bool) {
	return authHandler(true, cronsun.Administrator)(ctx)
}

func NewAdminAuthHandler(f func(ctx *Context)) BaseHandler {
	return BaseHandler{
		BeforeHandle: adminAuthHandler,
		Handle:       f,
	}
}

type Account struct {
	Role       cronsun.Role       `json:"role"`
	Email      string             `json:"email"`
	Status     cronsun.UserStatus `json:"status"`
	Session    bool               `json:"session"`
	CreateTime time.Time          `json:"createTime"`
}

func (admin *Administrator) GetAccountList(ctx *Context) {
	list, err := cronsun.GetAccounts(cronsun.AccountQuery{})
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	alist := make([]Account, len(list))
	for i := range list {
		alist[i] = Account{
			Role:       list[i].Role,
			Email:      list[i].Email,
			Status:     list[i].Status,
			Session:    list[i].Session != "",
			CreateTime: list[i].CreateTime,
		}
	}

	outJSONWithCode(ctx.W, http.StatusOK, alist)
}

func (admin *Administrator) GetAccount(ctx *Context) {
	vars := mux.Vars(ctx.R)
	email := strings.TrimSpace(vars[emailField])
	if email == "" {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "Email required.")
		return
	}

	u, err := cronsun.GetAccountByEmail(email)
	if err != nil {
		if errors.Is(err, cronsun.ErrNotFound) {
			outJSONWithCode(ctx.W, http.StatusNotFound, fmt.Sprintf("Email [%s] not found.", email))
		} else {
			outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		}
		return
	}

	outJSONWithCode(ctx.W, http.StatusOK, &Account{
		Role:       u.Role,
		Email:      u.Email,
		Status:     u.Status,
		Session:    u.Session != "",
		CreateTime: u.CreateTime,
	})
}

func (admin *Administrator) AddAccount(ctx *Context) {
	account := struct {
		Role     cronsun.Role `json:"role"`
		Email    string       `json:"email"`
		Password string       `json:"password"`
	}{}

	decoder := json.NewDecoder(ctx.R.Body)
	err := decoder.Decode(&account)
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusBadRequest, err.Error())
		return
	}
	_ = ctx.R.Body.Close()

	if !account.Role.Defined() {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "Account role undefined.")
		return
	}

	account.Email = strings.TrimSpace(account.Email)
	if account.Email == "" {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "Account email is required.")
		return
	}

	account.Password = strings.TrimSpace(account.Password)
	if account.Password == "" {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "Account password is required.")
		return
	}

	u, err := cronsun.GetAccountByEmail(account.Email)
	if err == nil || u != nil {
		outJSONWithCode(ctx.W, http.StatusConflict, fmt.Sprintf("Email [%s] has been used.", account.Email))
		return
	}
	if !errors.Is(err, cronsun.ErrNotFound) {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	salt := genSalt()
	err = cronsun.CreateAccount(&cronsun.Account{
		Role:     account.Role,
		Email:    account.Email,
		Salt:     salt,
		Status:   cronsun.UserActived,
		Password: encryptPassword(account.Password, salt),
	})
	if err != nil {
		if cronsun.IsUniqueViolation(err) {
			outJSONWithCode(ctx.W, http.StatusConflict, fmt.Sprintf("Email [%s] has been used.", account.Email))
			return
		}
		outJSONWithCode(ctx.W, http.StatusBadRequest, fmt.Sprintf("Failed to create user: %s.", err.Error()))
		return
	}

	outJSONWithCode(ctx.W, http.StatusNoContent, nil)
}

func (admin *Administrator) UpdateAccount(ctx *Context) {
	account := struct {
		Role        cronsun.Role       `json:"role"`
		OriginEmail string             `json:"originEmail"`
		Email       string             `json:"email"`
		Password    string             `json:"password"`
		Status      cronsun.UserStatus `json:"status"`
	}{}

	decoder := json.NewDecoder(ctx.R.Body)
	err := decoder.Decode(&account)
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusBadRequest, err.Error())
		return
	}
	_ = ctx.R.Body.Close()

	account.OriginEmail = strings.TrimSpace(account.OriginEmail)
	if account.OriginEmail == "" {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "Account origin email is required.")
		return
	}

	if !account.Role.Defined() {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "Account role undefined.")
		return
	}

	if !account.Status.Defined() {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "Account status undefined.")
		return
	}

	account.Email = strings.TrimSpace(account.Email)
	if account.Email == "" {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "Account email is required.")
		return
	}

	originAccount, err := cronsun.GetAccountByEmail(account.OriginEmail)
	if err != nil {
		if errors.Is(err, cronsun.ErrNotFound) {
			outJSONWithCode(ctx.W, http.StatusNotFound, "Email not found.")
		} else {
			outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		}
		return
	}

	if originAccount.Unchangeable && originAccount.Email != ctx.Session.Email {
		outJSONWithCode(ctx.W, http.StatusForbidden, "You can not change this account.")
		return
	}

	var update cronsun.AccountUpdate
	if !originAccount.Unchangeable {
		status := account.Status
		role := account.Role
		update.Status = &status
		update.Role = &role
	}

	if account.Email != account.OriginEmail {
		email := account.Email
		update.Email = &email
	}

	account.Password = strings.TrimSpace(account.Password)
	if account.Password != "" {
		salt := genSalt()
		password := encryptPassword(account.Password, salt)
		update.Salt = &salt
		update.Password = &password
	}

	if update.Empty() {
		outJSONWithCode(ctx.W, http.StatusOK, nil)
		return
	}

	err = cronsun.UpdateAccount(account.OriginEmail, update)
	if err != nil {
		switch {
		case errors.Is(err, cronsun.ErrNotFound):
			outJSONWithCode(ctx.W, http.StatusNotFound, "Email not found.")
		case cronsun.IsUniqueViolation(err):
			outJSONWithCode(ctx.W, http.StatusConflict, fmt.Sprintf("Email [%s] has been used.", account.Email))
		default:
			outJSONWithCode(ctx.W, http.StatusInternalServerError, fmt.Sprintf("Failed to update user: %s.", err.Error()))
		}
		return
	}

	admin.removeSession(account.Email)
	if ctx.Session.Email == originAccount.Email {
		if sessManager != nil {
			sessManager.CleanSeesionData(ctx.Session.ID())
		}
		ctx.Session.Discard()

		outJSONWithCode(ctx.W, http.StatusUnauthorized, nil)
		return
	}

	outJSONWithCode(ctx.W, http.StatusOK, nil)
}

func (admin *Administrator) removeSession(email string) {
	u, err := cronsun.GetAccountByEmail(email)
	if err != nil {
		log.Errorf("Failed to remove user [%s] session: %s", email, err.Error())
		return
	}

	if u.Session == "" {
		return
	}

	sessManager.CleanSeesionData(u.Session)
	empty := ""
	if err := cronsun.UpdateAccount(email, cronsun.AccountUpdate{Session: &empty}); err != nil {
		log.Errorf("Failed to clear user [%s] session field: %s", email, err.Error())
	}
}
