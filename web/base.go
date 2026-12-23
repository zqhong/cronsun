package web

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/log"
	"github.com/shunfei/cronsun/web/session"
)

const (
	emailField = "email"
)

var sessManager session.SessionManager

func InitServer() (*http.Server, error) {
	repo := cronsun.DefaultRepository()
	if repo == nil || repo.Sessions == nil {
		return nil, cronsun.ErrNotInitialized
	}
	webCfg := conf.Get().Web
	if webCfg == nil {
		return nil, cronsun.ErrNotInitialized
	}
	sessManager = session.NewManager(repo.Sessions, webCfg.Session)

	if err := checkAuthBasicData(); err != nil {
		return nil, err
	}

	return initRouters()
}

type Context struct {
	Data    map[any]any
	Session *session.Session
	todos   []func()
	R       *http.Request
	W       http.ResponseWriter
}

func newContext(w http.ResponseWriter, r *http.Request) *Context {
	return &Context{
		R:     r,
		W:     w,
		todos: make([]func(), 0, 2),
		Data:  make(map[any]any, 2),
	}
}

func (ctx *Context) Todo(f func()) {
	ctx.todos = append(ctx.todos, f)
}

func (ctx *Context) Done() {
	n := len(ctx.todos) - 1
	for i := n; i >= 0; i-- {
		ctx.todos[i]()
	}
}

type BaseHandler struct {
	Ctx          map[string]any
	BeforeHandle func(ctx *Context) (abort bool)
	Handle       func(ctx *Context)
}

func NewBaseHandler(f func(ctx *Context)) BaseHandler {
	return BaseHandler{
		BeforeHandle: authHandler(false, 0),
		Handle:       f,
	}
}

func NewAuthHandler(f func(ctx *Context), reqRole cronsun.Role) BaseHandler {
	return BaseHandler{
		BeforeHandle: authHandler(true, reqRole),
		Handle:       f,
	}
}

func authHandler(needAuth bool, reqRole cronsun.Role) func(*Context) bool {
	return func(ctx *Context) (abort bool) {
		var err error
		ctx.Session, err = sessManager.Get(ctx.W, ctx.R)
		if ctx.Session != nil {
			ctx.Todo(func() {
				if ctx.Session.Dirty() {
					_ = ctx.Session.Store()
					return
				}
				if ctx.Session.Email != "" {
					_ = ctx.Session.Touch()
				}
			})
		}

		if err != nil {
			outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
			abort = true
			return
		}

		web := conf.Get().Web
		if web == nil || !web.Auth.Enabled || !needAuth {
			return
		}

		if len(ctx.Session.Email) < 1 {
			outJSONWithCode(ctx.W, http.StatusUnauthorized, "please login.")
			abort = true
			return
		}

		if r, ok := ctx.Session.Data["role"]; !ok {
			outJSONWithCode(ctx.W, http.StatusUnauthorized, "role unknow.")
			abort = true
			return
		} else if role, ok := r.(cronsun.Role); !ok {
			outJSONWithCode(ctx.W, http.StatusUnauthorized, "role unknow.")
			abort = true
			return
		} else if role > reqRole { // Lower number has more power.
			outJSONWithCode(ctx.W, http.StatusUnauthorized, "higher role permission is required.")
			abort = true
			return
		}

		return
	}
}

func (b BaseHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	defer func() {
		// handle all the error
		panicErr := recover()
		if panicErr == nil {
			return
		}

		var stack string
		var buf bytes.Buffer
		buf.Write(debug.Stack())
		stack = buf.String()

		outJSONWithCode(w, http.StatusInternalServerError, "Internal Server Error")

		log.Errorf("%v\n\n%s\n", panicErr, stack)
	}()

	ctx := newContext(w, r)
	defer ctx.Done()

	if b.BeforeHandle != nil {
		abort := b.BeforeHandle(ctx)
		if abort {
			return
		}
	}
	b.Handle(ctx)
}

func outJSONWithCode(w http.ResponseWriter, httpCode int, data any) {
	w.Header().Set("Content-Type", "application/json")
	b, err := json.Marshal(data)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = fmt.Fprint(w, `{"error":"json.Marshal error"}`)
		return
	}
	w.WriteHeader(httpCode)
	_, _ = fmt.Fprint(w, string(b))
}

func outJSON(w http.ResponseWriter, data any) {
	outJSONWithCode(w, http.StatusOK, data)
}

func getStringArrayFromQuery(name string, r *http.Request) (arr []string) {
	val := strings.TrimSpace(r.FormValue(name))
	if val == "" {
		return
	}

	return strings.Split(val, ",")
}

func getPage(page string) int {
	p, err := strconv.Atoi(page)
	if err != nil || p < 1 {
		p = 1
	}

	return p
}

func getPageSize(ps string) int {
	p, err := strconv.Atoi(ps)
	if err != nil || p < 1 {
		p = 50
	} else if p > 200 {
		p = 200
	}
	return p
}

func getTime(t string) time.Time {
	t = strings.TrimSpace(t)
	parsed, _ := time.ParseInLocation("2006-01-02", t, time.Local)
	return parsed
}

func getStringVal(n string, r *http.Request) string {
	return strings.TrimSpace(r.FormValue(n))
}

func InStringArray(k string, ss []string) bool {
	return slices.Contains(ss, k)
}

func UniqueStringArray(a []string) []string {
	al := len(a)
	if al == 0 {
		return a
	}

	ret := make([]string, al)
	index := 0

loopa:
	for i := range al {
		for j := range index {
			if a[i] == ret[j] {
				continue loopa
			}
		}
		ret[index] = a[i]
		index++
	}

	return ret[:index]
}

// 返回存在于 a 且不存在于 b 中的元素集合
func SubtractStringArray(a, b []string) (c []string) {
	c = []string{}

	for _, _a := range a {
		if !InStringArray(_a, b) {
			c = append(c, _a)
		}
	}

	return
}
