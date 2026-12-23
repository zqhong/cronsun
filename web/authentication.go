package web

import (
	"crypto/md5" //nolint:gosec // 兼容历史账号的 MD5 密码哈希，更换算法会导致已有账号无法登录
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/log"
	"github.com/shunfei/cronsun/utils"
)

func checkAuthBasicData() error {
	if web := conf.Get().Web; web != nil && web.Auth.Enabled {
		log.Infof("Authentication enabled.")

		list, err := cronsun.GetAccounts(cronsun.AccountQuery{Role: cronsun.Administrator, Status: cronsun.UserActived})
		if err != nil {
			return fmt.Errorf("failed to check available Administrators: %s", err.Error())
		}

		if len(list) == 0 {
			// create a default administrator with admin@admin.com/admin
			// the email and password can be change from the user profile page.
			salt := genSalt()
			err = cronsun.CreateAccount(&cronsun.Account{
				Role:         cronsun.Administrator,
				Email:        "admin@admin.com",
				Salt:         salt,
				Password:     encryptPassword("admin", salt),
				Status:       cronsun.UserActived,
				Unchangeable: true,
			})
			if err != nil {
				return fmt.Errorf("failed to create default Administrators: %s", err.Error())
			}
		}

		if err = cronsun.EnsureAccountIndex(); err != nil {
			log.Warnf("Failed to make db index on the `user` collection: %s.", err.Error())
		}
	}

	return nil
}

func encryptPassword(pwd, salt string) string {
	m := md5.Sum([]byte(pwd + salt)) //nolint:gosec // 兼容历史账号的 MD5 密码哈希
	m = md5.Sum(m[:])                //nolint:gosec // 兼容历史账号的 MD5 密码哈希
	return hex.EncodeToString(m[:])
}

func genSalt() string {
	return utils.RandString(8)
}

type Authentication struct{}

func (a *Authentication) GetAuthSession(ctx *Context) {
	web := conf.Get().Web
	authInfo := &struct {
		Role        cronsun.Role `json:"role,omitempty"`
		Email       string       `json:"email,omitempty"`
		EnabledAuth bool         `json:"enabledAuth"`
	}{}

	if web == nil || !web.Auth.Enabled {
		outJSONWithCode(ctx.W, http.StatusOK, authInfo)
		return
	}

	authInfo.EnabledAuth = true

	if ctx.Session.Email != "" {
		role, ok := ctx.Session.Data["role"].(cronsun.Role)
		if !ok {
			outJSONWithCode(ctx.W, http.StatusUnauthorized, "role unknow.")
			return
		}
		authInfo.Email = ctx.Session.Email
		authInfo.Role = role
		outJSONWithCode(ctx.W, http.StatusOK, authInfo)
		return
	}

	if getStringVal("check", ctx.R) != "" {
		outJSONWithCode(ctx.W, http.StatusUnauthorized, nil)
		return
	}

	email := getStringVal(emailField, ctx.R)
	password := getStringVal("password", ctx.R)
	remember := getStringVal("remember", ctx.R) == "on"

	u, err := cronsun.GetAccountByEmail(email)
	if err != nil {
		if errors.Is(err, cronsun.ErrNotFound) {
			outJSONWithCode(ctx.W, http.StatusNotFound, "User ["+email+"] not found.")
		} else {
			outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		}
		return
	}

	if u.Password != encryptPassword(password, u.Salt) {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "Incorrect password.")
		return
	}

	if u.Status != cronsun.UserActived {
		outJSONWithCode(ctx.W, http.StatusForbidden, "Access deny.")
		return
	}

	if sessManager == nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, cronsun.ErrNotInitialized.Error())
		return
	}
	// 登录成功后轮换会话 ID，避免攻击者预置的会话 Cookie 被沿用。
	if err = sessManager.Renew(ctx.W, ctx.R, ctx.Session); err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	if !remember {
		//nolint:gosec // 兼容 HTTP 部署，仅在 TLS 直连时启用 Secure
		http.SetCookie(ctx.W, &http.Cookie{
			Name:     web.Session.CookieName,
			Value:    ctx.Session.ID(),
			Path:     "/",
			HttpOnly: true,
			Secure:   ctx.R.TLS != nil,
			SameSite: http.SameSiteLaxMode,
			MaxAge:   0,
		})
	}

	ctx.Session.Email = u.Email
	ctx.Session.Data["role"] = u.Role
	_ = ctx.Session.Store()

	authInfo.Role = u.Role
	authInfo.Email = u.Email

	sessionID := ctx.Session.ID()
	if err = cronsun.UpdateAccount(email, cronsun.AccountUpdate{Session: &sessionID}); err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}
	outJSONWithCode(ctx.W, http.StatusOK, authInfo)
}

func (a *Authentication) DeleteAuthSession(ctx *Context) {
	ctx.Session.Email = ""
	delete(ctx.Session.Data, "role")
	_ = ctx.Session.Store()

	outJSONWithCode(ctx.W, http.StatusOK, nil)
}

func (a *Authentication) SetPassword(ctx *Context) {
	sp := &struct {
		Password    string `json:"password"`
		NewPassword string `json:"newPassword"`
	}{}

	decoder := json.NewDecoder(ctx.R.Body)
	err := decoder.Decode(&sp)
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusBadRequest, err.Error())
		return
	}
	_ = ctx.R.Body.Close()

	sp.Password = strings.TrimSpace(sp.Password)
	sp.NewPassword = strings.TrimSpace(sp.NewPassword)
	if sp.Password == "" {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "Passowrd is required.")
		return
	}
	if sp.NewPassword == "" {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "New passowrd is required.")
		return
	}

	email := ctx.Session.Email
	u, err := cronsun.GetAccountByEmail(email)
	if err != nil {
		if errors.Is(err, cronsun.ErrNotFound) {
			outJSONWithCode(ctx.W, http.StatusNotFound, "User ["+email+"] not found.")
		} else {
			outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		}
		return
	}

	if u.Password != encryptPassword(sp.Password, u.Salt) {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "Incorrect password.")
		return
	}

	salt := genSalt()
	password := encryptPassword(sp.NewPassword, salt)
	emptySession := ""
	update := cronsun.AccountUpdate{
		Salt:     &salt,
		Password: &password,
		Session:  &emptySession,
	}

	if err = cronsun.UpdateAccount(email, update); err != nil {
		if errors.Is(err, cronsun.ErrNotFound) {
			outJSONWithCode(ctx.W, http.StatusNotFound, "User ["+email+"] not found.")
		} else {
			outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		}
		return
	}
	// 密码变更后使旧会话失效，避免已泄露的会话继续有效。
	if u.Session != "" && sessManager != nil {
		sessManager.CleanSeesionData(u.Session)
	}

	outJSONWithCode(ctx.W, http.StatusOK, nil)
}
